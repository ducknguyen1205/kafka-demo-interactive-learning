import { useEffect, useState } from 'react'
import type { KafkaEvent } from '../types/KafkaTypes'

interface MessageBubble {
  id: string
  key: string
  offset: number
}

interface PartitionLaneProps {
  partition: number
  latestProduced: KafkaEvent | null
}

const PARTITION_STYLES = [
  { border: 'border-blue-600',   text: 'text-blue-300',   badge: 'bg-blue-900 text-blue-200' },
  { border: 'border-purple-600', text: 'text-purple-300', badge: 'bg-purple-900 text-purple-200' },
  { border: 'border-teal-600',   text: 'text-teal-300',   badge: 'bg-teal-900 text-teal-200' },
]

export function PartitionView({ events }: { events: KafkaEvent[] }) {
  return (
    <div className="bg-gray-900 border border-gray-700 rounded-xl p-4">
      <div className="text-xs font-bold uppercase tracking-widest text-gray-400 mb-3">
        Topic: <span className="text-gray-200">orders</span>
        <span className="ml-2 text-gray-600">· 3 partitions · same key always → same partition</span>
      </div>
      <div className="grid grid-cols-3 gap-3">
        {[0, 1, 2].map((p) => {
          const latest = events.find(
            (e) => e.type === 'PRODUCED' && e.partition === p
          ) ?? null
          return <PartitionLane key={p} partition={p} latestProduced={latest} />
        })}
      </div>
    </div>
  )
}

function PartitionLane({ partition, latestProduced }: PartitionLaneProps) {
  const [active, setActive] = useState(false)
  const [messages, setMessages] = useState<MessageBubble[]>([])
  const style = PARTITION_STYLES[partition]

  useEffect(() => {
    if (!latestProduced) return

    setActive(true)
    const timer = setTimeout(() => setActive(false), 500)

    setMessages((prev) => {
      const bubble: MessageBubble = {
        id: `${latestProduced.offset ?? 0}-${Date.now()}`,
        key: latestProduced.key ?? '?',
        offset: latestProduced.offset ?? 0,
      }
      return [bubble, ...prev].slice(0, 8)
    })

    return () => clearTimeout(timer)
  }, [latestProduced])

  return (
    <div
      className={`border rounded-lg p-3 min-h-[160px] transition-all duration-300
        ${active
          ? `partition-active ${style.border} bg-yellow-900/20`
          : `${style.border} bg-gray-800`}`}
    >
      <div className={`text-xs font-bold mb-2 ${style.text}`}>
        Partition {partition}
      </div>

      <div className="space-y-1">
        {messages.length === 0 ? (
          <div className="text-xs text-gray-600 text-center pt-4">empty</div>
        ) : (
          messages.map((msg, i) => (
            <div
              key={msg.id}
              className={`text-xs px-2 py-0.5 rounded bg-gray-900 flex justify-between gap-1
                ${i === 0 ? 'message-fly' : ''}`}
            >
              <span className="text-gray-300 truncate">{msg.key}</span>
              <span className="text-gray-600 flex-shrink-0">@{msg.offset}</span>
            </div>
          ))
        )}
      </div>
    </div>
  )
}
