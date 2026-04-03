import type { KafkaEvent, Order } from '../types/KafkaTypes'
import { orderApi } from '../api/orders'

interface Props {
  dltMessages: KafkaEvent[]
}

export function DltPanel({ dltMessages }: Props) {
  const handleReplay = (order: Order) => {
    orderApi.replayDlt(order)
  }

  return (
    <div className="bg-gray-900 border border-red-900/50 rounded-xl p-4">
      <div className="flex items-center gap-2 mb-3 flex-wrap">
        <span className="text-xs font-bold uppercase tracking-widest text-gray-400">
          Dead Letter Queue
        </span>
        <span className="text-xs px-2 py-0.5 rounded bg-gray-800 text-gray-400 font-mono">
          orders-dlt
        </span>
        {dltMessages.length > 0 && (
          <span className="text-xs px-1.5 py-0.5 rounded-full bg-red-700 text-red-100 font-bold">
            {dltMessages.length}
          </span>
        )}
      </div>

      {dltMessages.length === 0 ? (
        <div className="text-xs text-gray-600 text-center py-6">
          No dead letters yet.
          <br />
          <span className="text-gray-700">Set failure rate &gt; 0% and produce messages.</span>
        </div>
      ) : (
        <div className="space-y-2 overflow-y-auto max-h-64 pr-1">
          {dltMessages.map((msg, i) => (
            <div key={i} className="border border-red-900/40 bg-red-950/20 rounded-lg p-2.5 text-xs">
              <div className="flex items-start justify-between gap-2">
                <div className="space-y-1 min-w-0">
                  <div className="flex gap-2 text-gray-500 flex-wrap">
                    <span>orig: P{msg.originalPartition}@{msg.originalOffset}</span>
                    <span className="text-gray-700">→</span>
                    <span>dlt: P{msg.partition}@{msg.offset}</span>
                  </div>
                  <div className="text-red-400 truncate">
                    {msg.error}
                  </div>
                  {msg.data && (
                    <div className="text-gray-600 font-mono truncate">
                      {(msg.data as Order).orderId?.substring(0, 8)}…
                      {' | '}{(msg.data as Order).customerId}
                      {' | '}{(msg.data as Order).product}
                    </div>
                  )}
                </div>
                {msg.data && (
                  <button
                    onClick={() => handleReplay(msg.data as Order)}
                    className="flex-shrink-0 text-xs px-2 py-1 rounded bg-gray-700 hover:bg-gray-600 text-gray-300 transition-colors whitespace-nowrap"
                  >
                    ↺ Replay
                  </button>
                )}
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  )
}
