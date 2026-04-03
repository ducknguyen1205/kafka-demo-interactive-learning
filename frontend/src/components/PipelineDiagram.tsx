import { useEffect, useState } from 'react'
import type { KafkaEvent } from '../types/KafkaTypes'

interface Stage {
  id: string
  label: string
  sublabel: string
  icon: string
  description: string
}

const STAGES: Stage[] = [
  {
    id: 'producer',
    label: 'Producer',
    sublabel: 'OrderProducerService',
    icon: '📤',
    description: 'Order serialized to JSON, sent with customerId as partition key',
  },
  {
    id: 'topic',
    label: 'orders topic',
    sublabel: '3 partitions',
    icon: '📦',
    description: 'Key hashed → consistent partition. Same customer = same partition = ordered',
  },
  {
    id: 'broker',
    label: 'Kafka Broker',
    sublabel: 'KRaft mode',
    icon: '⚙️',
    description: 'Message durably written to the partition log with an offset number',
  },
  {
    id: 'consumer',
    label: 'Consumer Group',
    sublabel: 'order-processors',
    icon: '📥',
    description: 'Each consumer owns assigned partitions. DefaultErrorHandler retries on failure',
  },
  {
    id: 'ui',
    label: 'React UI',
    sublabel: 'WebSocket/STOMP',
    icon: '🖥️',
    description: 'Metrics and events pushed in real-time — no polling needed',
  },
]

interface Props {
  latestEvent: KafkaEvent | null
}

export function PipelineDiagram({ latestEvent }: Props) {
  const [activeIndex, setActiveIndex] = useState(-1)

  useEffect(() => {
    if (!latestEvent || latestEvent.type === 'METRICS') return

    let index = 0
    const advance = () => {
      setActiveIndex(index)
      index++
      if (index < STAGES.length) {
        setTimeout(advance, 300)
      } else {
        setTimeout(() => setActiveIndex(-1), 400)
      }
    }
    advance()
  }, [latestEvent])

  return (
    <div className="bg-gray-900 border border-gray-700 rounded-xl p-4 mb-4">
      <div className="flex items-center gap-3 mb-4">
        <span className="text-xs font-bold uppercase tracking-widest text-gray-400">
          Kafka Pipeline
        </span>
        {latestEvent && latestEvent.type !== 'METRICS' && (
          <span className="px-2 py-0.5 rounded text-xs bg-blue-900 text-blue-300 animate-pulse">
            {latestEvent.type} flowing
          </span>
        )}
      </div>

      <div className="flex items-stretch gap-1">
        {STAGES.map((stage, i) => (
          <div key={stage.id} className="flex items-center flex-1 min-w-0">
            <div
              className={`flex-1 rounded-lg border px-2 py-3 text-center transition-all duration-200
                ${activeIndex === i
                  ? 'stage-active border-green-400 bg-green-900/40 text-green-300'
                  : 'border-gray-600 bg-gray-800 text-gray-300'}`}
            >
              <div className="text-xl mb-1">{stage.icon}</div>
              <div className="text-xs font-bold leading-tight truncate">{stage.label}</div>
              <div className="text-xs text-gray-500 mt-0.5 leading-tight truncate">{stage.sublabel}</div>
            </div>
            {i < STAGES.length - 1 && (
              <div
                className={`flex-shrink-0 mx-1 text-base font-bold transition-colors duration-200
                  ${activeIndex === i ? 'text-blue-400' : 'text-gray-700'}`}
              >
                →
              </div>
            )}
          </div>
        ))}
      </div>

      <div className="mt-3 grid gap-1 text-center" style={{ gridTemplateColumns: `repeat(${STAGES.length}, 1fr)` }}>
        {STAGES.map((stage, i) => (
          <p
            key={stage.id}
            className={`text-xs px-1 leading-tight transition-colors duration-200
              ${activeIndex === i ? 'text-blue-300' : 'text-gray-600'}`}
          >
            {stage.description}
          </p>
        ))}
      </div>
    </div>
  )
}
