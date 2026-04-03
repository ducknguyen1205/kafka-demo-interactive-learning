import type { KafkaEvent } from '../types/KafkaTypes'

interface Props {
  latestMetrics: KafkaEvent | null
  isRebalancing: boolean
}

const PARTITION_BADGES: Record<number, string> = {
  0: 'bg-blue-800 text-blue-200',
  1: 'bg-purple-800 text-purple-200',
  2: 'bg-teal-800 text-teal-200',
}

export function ConsumerGroupPanel({ latestMetrics, isRebalancing }: Props) {
  const assignments = latestMetrics?.assignments ?? {}
  const groupState = latestMetrics?.groupState ?? 'UNKNOWN'
  const entries = Object.entries(assignments)

  return (
    <div className="bg-gray-900 border border-gray-700 rounded-xl p-4">
      <div className="flex items-center justify-between mb-3 gap-2 flex-wrap">
        <span className="text-xs font-bold uppercase tracking-widest text-gray-400">
          Consumer Group
        </span>
        <span
          className={`text-xs px-2 py-0.5 rounded font-bold
            ${groupState === 'STABLE'
              ? 'bg-green-900 text-green-300'
              : 'bg-yellow-900 text-yellow-300'}`}
        >
          {groupState}
        </span>
      </div>

      <div className="text-xs text-gray-600 mb-3">order-processors</div>

      {entries.length === 0 ? (
        <div className="text-xs text-gray-600 text-center py-4">
          No consumers connected yet
        </div>
      ) : (
        <div className="space-y-2">
          {entries.map(([consumerId, partitions]) => (
            <div
              key={consumerId}
              className={`border border-gray-700 rounded-lg p-2.5
                ${isRebalancing ? 'rebalancing border-yellow-700/50' : ''}`}
            >
              <div className="text-xs text-gray-500 mb-1.5 truncate font-mono">
                {consumerId}
              </div>
              <div className="flex gap-1 flex-wrap">
                {partitions.length === 0 ? (
                  <span className="text-xs text-gray-600">no partitions</span>
                ) : (
                  partitions.map((p) => (
                    <span
                      key={p}
                      className={`text-xs px-1.5 py-0.5 rounded font-bold
                        ${PARTITION_BADGES[p] ?? 'bg-gray-700 text-gray-300'}`}
                    >
                      P{p}
                    </span>
                  ))
                )}
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  )
}
