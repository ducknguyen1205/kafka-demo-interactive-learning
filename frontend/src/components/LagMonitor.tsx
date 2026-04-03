import type { KafkaEvent } from '../types/KafkaTypes'

interface Props {
  latestMetrics: KafkaEvent | null
}

function lagBarColor(lag: number): string {
  if (lag > 500) return 'bg-red-500'
  if (lag > 100) return 'bg-yellow-500'
  return 'bg-green-500'
}

function lagTextColor(lag: number): string {
  if (lag > 500) return 'text-red-400'
  if (lag > 100) return 'text-yellow-400'
  return 'text-green-400'
}

export function LagMonitor({ latestMetrics }: Props) {
  const lag: Record<number, number> = latestMetrics?.lag
    ? Object.fromEntries(Object.entries(latestMetrics.lag).map(([k, v]) => [Number(k), v]))
    : { 0: 0, 1: 0, 2: 0 }

  const values = Object.values(lag)
  const maxLag = Math.max(...values, 1)
  const totalLag = values.reduce((a, b) => a + b, 0)

  return (
    <div className="bg-gray-900 border border-gray-700 rounded-xl p-4">
      <div className="flex items-center justify-between mb-3">
        <span className="text-xs font-bold uppercase tracking-widest text-gray-400">
          Consumer Lag
        </span>
        <span className={`text-xs font-bold ${lagTextColor(totalLag)}`}>
          {totalLag} total
        </span>
      </div>

      <div className="space-y-3">
        {[0, 1, 2].map((partition) => {
          const partLag = lag[partition] ?? 0
          const pct = Math.min((partLag / maxLag) * 100, 100)

          return (
            <div key={partition}>
              <div className="flex justify-between text-xs mb-1">
                <span className="text-gray-400">Partition {partition}</span>
                <span className={`font-bold font-mono ${lagTextColor(partLag)}`}>
                  {partLag}
                </span>
              </div>
              <div className="h-3 bg-gray-800 rounded overflow-hidden">
                <div
                  className={`h-full rounded transition-all duration-500 ${lagBarColor(partLag)}`}
                  style={{ width: `${pct}%` }}
                />
              </div>
            </div>
          )
        })}
      </div>

      <div className="mt-3 flex gap-4 text-xs text-gray-600">
        <span className="flex items-center gap-1">
          <span className="w-2 h-2 rounded-full bg-green-500 inline-block" />
          &lt;100 OK
        </span>
        <span className="flex items-center gap-1">
          <span className="w-2 h-2 rounded-full bg-yellow-500 inline-block" />
          100–500 warn
        </span>
        <span className="flex items-center gap-1">
          <span className="w-2 h-2 rounded-full bg-red-500 inline-block" />
          &gt;500 critical
        </span>
      </div>
    </div>
  )
}
