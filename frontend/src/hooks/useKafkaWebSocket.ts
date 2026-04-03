import { useEffect, useRef, useState } from 'react'
import { Client } from '@stomp/stompjs'
import SockJS from 'sockjs-client'
import type { KafkaEvent } from '../types/KafkaTypes'

export type ConnectionStatus = 'connecting' | 'connected' | 'disconnected'

const MAX_EVENTS = 100

export function useKafkaWebSocket() {
  const [events, setEvents] = useState<KafkaEvent[]>([])
  const [status, setStatus] = useState<ConnectionStatus>('connecting')
  const clientRef = useRef<Client | null>(null)

  useEffect(() => {
    const client = new Client({
      webSocketFactory: () => new SockJS('/ws'),
      reconnectDelay: 3000,
      onConnect: () => {
        setStatus('connected')
        client.subscribe('/topic/kafka-events', (message) => {
          const event: KafkaEvent = JSON.parse(message.body)
          setEvents((prev) => [event, ...prev].slice(0, MAX_EVENTS))
        })
      },
      onDisconnect: () => setStatus('disconnected'),
      onStompError: () => setStatus('disconnected'),
    })

    client.activate()
    clientRef.current = client

    return () => { client.deactivate() }
  }, [])

  const clearEvents = () => setEvents([])

  // Latest METRICS event — drives LagMonitor and ConsumerGroupPanel
  const latestMetrics = events.find((e) => e.type === 'METRICS') ?? null

  // DLT messages only — drives DltPanel
  const dltMessages = events.filter((e) => e.type === 'DLT')

  // True if a REBALANCE event arrived and the group hasn't settled to STABLE yet
  const isRebalancing =
    events.some((e) => e.type === 'REBALANCE') &&
    latestMetrics?.groupState !== 'STABLE'

  return { events, status, clearEvents, latestMetrics, dltMessages, isRebalancing }
}
