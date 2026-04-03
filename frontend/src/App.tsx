import { useKafkaWebSocket } from './hooks/useKafkaWebSocket'
import { PipelineDiagram } from './components/PipelineDiagram'
import { PartitionView } from './components/PartitionView'
import { ConsumerGroupPanel } from './components/ConsumerGroupPanel'
import { LagMonitor } from './components/LagMonitor'
import { MessageFeed } from './components/MessageFeed'
import { DltPanel } from './components/DltPanel'
import { ControlPanel } from './components/ControlPanel'

export default function App() {
  const { events, status, clearEvents, latestMetrics, dltMessages, isRebalancing } =
    useKafkaWebSocket()

  const latestActionEvent = events.find((e) => e.type !== 'METRICS') ?? null
  const groupState = latestMetrics?.groupState ?? 'UNKNOWN'

  const producedCount = events.filter((e) => e.type === 'PRODUCED').length
  const consumedCount = events.filter((e) => e.type === 'CONSUMED').length
  const dltCount      = events.filter((e) => e.type === 'DLT').length

  return (
    <div className="min-h-screen flex flex-col p-4 max-w-screen-2xl mx-auto">

      {/* Header */}
      <header className="mb-4">
        <div className="flex items-center justify-between flex-wrap gap-3">
          <div>
            <h1 className="text-xl font-bold text-white tracking-tight">
              Apache Kafka Demo
            </h1>
            <p className="text-xs text-gray-500 mt-0.5">
              Interactive visualization — partitions · consumer groups · lag · retries · DLT
            </p>
          </div>
          <div className="flex gap-5 text-xs text-gray-400">
            <span>Produced: <span className="text-blue-400 font-bold font-mono">{producedCount}</span></span>
            <span>Consumed: <span className="text-green-400 font-bold font-mono">{consumedCount}</span></span>
            <span>DLT: <span className="text-red-400 font-bold font-mono">{dltCount}</span></span>
          </div>
        </div>
      </header>

      {/* Animated pipeline */}
      <PipelineDiagram latestEvent={latestActionEvent} />

      {/* Main grid: left column (visuals) + right column (controls) */}
      <div className="grid grid-cols-1 xl:grid-cols-[1fr_300px] gap-4 mb-4">

        <div className="space-y-4">
          {/* Partition lanes */}
          <PartitionView events={events} />

          {/* Consumer group + lag side by side */}
          <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
            <ConsumerGroupPanel latestMetrics={latestMetrics} isRebalancing={isRebalancing} />
            <LagMonitor latestMetrics={latestMetrics} />
          </div>
        </div>

        {/* Scenario controls */}
        <ControlPanel isRebalancing={isRebalancing} groupState={groupState} />
      </div>

      {/* Bottom row: live event feed + DLT panel */}
      <div className="grid grid-cols-1 lg:grid-cols-[55%_45%] gap-4">
        <div
          className="bg-gray-900 border border-gray-700 rounded-xl p-4 flex flex-col overflow-hidden"
          style={{ minHeight: '220px', maxHeight: '340px' }}
        >
          <MessageFeed events={events} status={status} onClear={clearEvents} />
        </div>
        <DltPanel dltMessages={dltMessages} />
      </div>

      {/* Footer */}
      <footer className="mt-4 text-center text-xs text-gray-700">
        Producer → Topic (3 partitions) → Consumer Group → WebSocket → React
        {' · '}
        <a
          href="http://localhost:8090"
          target="_blank"
          rel="noreferrer"
          className="hover:text-gray-500 transition-colors"
        >
          Redpanda Console ↗
        </a>
      </footer>
    </div>
  )
}
