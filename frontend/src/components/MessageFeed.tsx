import type { ConnectionStatus } from '../hooks/useKafkaWebSocket'
import type { KafkaEvent } from '../types/KafkaTypes'

const TYPE_STYLES: Record<string, { border: string; badge: string }> = {
  PRODUCED:  { border: 'border-l-blue-500',   badge: 'bg-blue-900 text-blue-300' },
  CONSUMED:  { border: 'border-l-green-500',  badge: 'bg-green-900 text-green-300' },
  FAILED:    { border: 'border-l-orange-500', badge: 'bg-orange-900 text-orange-300' },
  DLT:       { border: 'border-l-red-500',    badge: 'bg-red-900 text-red-300' },
  REBALANCE: { border: 'border-l-yellow-500', badge: 'bg-yellow-900 text-yellow-300' },
}

const STATUS_DOT: Record<ConnectionStatus, string> = {
  connecting:   'bg-yellow-400 animate-pulse',
  connected:    'bg-green-400',
  disconnected: 'bg-red-500',
}

interface Props {
  events: KafkaEvent[]
  status: ConnectionStatus
  onClear: () => void
}

export function MessageFeed({ events, status, onClear }: Props) {
  // Filter out METRICS events — those are consumed by LagMonitor / ConsumerGroupPanel
  const feedEvents = events.filter((e) => e.type !== 'METRICS')

  return (
    <div className="flex flex-col h-full">
      <div className="flex items-center justify-between mb-3">
        <div className="flex items-center gap-2">
          <span className={`w-2.5 h-2.5 rounded-full flex-shrink-0 ${STATUS_DOT[status]}`} />
          <span className="font-bold text-sm text-gray-200">Live Events</span>
          <span className="text-xs text-gray-500 capitalize">({status})</span>
        </div>
        {feedEvents.length > 0 && (
          <button
            onClick={onClear}
            className="text-xs text-gray-600 hover:text-gray-400 transition-colors"
          >
            clear
          </button>
        )}
      </div>

      <div className="flex-1 overflow-y-auto space-y-1.5 pr-1">
        {feedEvents.length === 0 ? (
          <div className="text-center text-gray-600 text-sm mt-12">
            <p className="text-3xl mb-3">📨</p>
            <p>Waiting for Kafka events…</p>
            <p className="mt-1 text-xs">Produce an order to see events appear here.</p>
          </div>
        ) : (
          feedEvents.map((e, i) => <EventRow key={i} event={e} />)
        )}
      </div>
    </div>
  )
}

function EventRow({ event }: { event: KafkaEvent }) {
  const style = TYPE_STYLES[event.type] ?? TYPE_STYLES.PRODUCED

  return (
    <div
      className={`border border-gray-700 border-l-4 ${style.border} bg-gray-900 rounded-lg p-2 text-xs`}
    >
      <div className="flex items-center justify-between gap-2 flex-wrap">
        <div className="flex items-center gap-1.5 flex-wrap">
          <span className={`px-1.5 py-0.5 rounded font-bold ${style.badge}`}>
            {event.type}
          </span>
          {event.partition !== undefined && (
            <span className="text-gray-400">P{event.partition}</span>
          )}
          {event.offset !== undefined && (
            <span className="text-gray-600 font-mono">@{event.offset}</span>
          )}
          {event.key && (
            <span className="text-gray-500 truncate max-w-[100px]">{event.key}</span>
          )}
          {event.consumerId && (
            <span className="text-gray-600">{event.consumerId}</span>
          )}
          {event.error && (
            <span className="text-red-400 truncate max-w-[180px]">{event.error}</span>
          )}
          {event.groupState && (
            <span className="text-yellow-400">{event.groupState}</span>
          )}
          {event.rebalanceReason && (
            <span className="text-gray-500 truncate max-w-[160px]">{event.rebalanceReason}</span>
          )}
        </div>
        {event.processingMs !== undefined && (
          <span className="text-gray-600 flex-shrink-0">{event.processingMs}ms</span>
        )}
      </div>
    </div>
  )
}
