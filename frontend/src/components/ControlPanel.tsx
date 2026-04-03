import { useState } from 'react'
import { orderApi } from '../api/orders'
import type { ScenarioControl } from '../types/KafkaTypes'

const CUSTOMER_IDS = ['cust-alice', 'cust-bob', 'cust-carol', 'cust-dave', 'cust-eve']
const PRODUCTS = ['Laptop', 'Keyboard', 'Monitor', 'Mouse', 'Headphones']

interface Props {
  isRebalancing: boolean
  groupState: string
}

export function ControlPanel({ isRebalancing, groupState }: Props) {
  const [customerId, setCustomerId] = useState(CUSTOMER_IDS[0])
  const [product, setProduct] = useState(PRODUCTS[0])
  const [amount, setAmount] = useState('99.99')
  const [count, setCount] = useState(1)
  const [slowMode, setSlowMode] = useState(false)
  const [failureRate, setFailureRate] = useState(0)
  const [consumerCount, setConsumerCount] = useState(1)
  const [idempotentMode, setIdempotentMode] = useState(true)
  const [producing, setProducing] = useState(false)

  const applyControl = (patch: ScenarioControl) => {
    orderApi.control(patch)
  }

  const handleProduce = async () => {
    setProducing(true)
    try {
      await orderApi.produce({
        customerId,
        product,
        amount: parseFloat(amount) || 1,
        count,
      })
    } finally {
      setProducing(false)
    }
  }

  const handleSlowMode = (enabled: boolean) => {
    setSlowMode(enabled)
    applyControl({ slowMode: enabled })
  }

  const handleFailureRate = (rate: number) => {
    setFailureRate(rate)
    applyControl({ failureRate: rate })
  }

  const handleConsumerCount = (c: number) => {
    setConsumerCount(c)
    applyControl({ consumerCount: c })
  }

  const handleIdempotentMode = (enabled: boolean) => {
    setIdempotentMode(enabled)
    applyControl({ idempotentMode: enabled })
  }

  return (
    <div className="bg-gray-900 border border-gray-700 rounded-xl p-4 space-y-5">
      <h2 className="text-xs font-bold uppercase tracking-widest text-gray-300">
        Scenario Controls
      </h2>

      {/* Scenario 1: Produce Orders */}
      <section className="space-y-2">
        <div className="text-xs text-blue-400 font-bold uppercase tracking-wide">
          1 — Partition Distribution
        </div>
        <div className="grid grid-cols-2 gap-2">
          <div>
            <label className="text-xs text-gray-500 block mb-1">Customer ID (key)</label>
            <select
              value={customerId}
              onChange={(e) => setCustomerId(e.target.value)}
              className="w-full bg-gray-800 border border-gray-600 rounded px-2 py-1 text-xs text-gray-200 focus:outline-none focus:border-blue-500"
            >
              {CUSTOMER_IDS.map((id) => <option key={id} value={id}>{id}</option>)}
            </select>
          </div>
          <div>
            <label className="text-xs text-gray-500 block mb-1">Product</label>
            <select
              value={product}
              onChange={(e) => setProduct(e.target.value)}
              className="w-full bg-gray-800 border border-gray-600 rounded px-2 py-1 text-xs text-gray-200 focus:outline-none focus:border-blue-500"
            >
              {PRODUCTS.map((p) => <option key={p} value={p}>{p}</option>)}
            </select>
          </div>
        </div>
        <div className="grid grid-cols-2 gap-2">
          <div>
            <label className="text-xs text-gray-500 block mb-1">Amount ($)</label>
            <input
              type="number"
              value={amount}
              onChange={(e) => setAmount(e.target.value)}
              className="w-full bg-gray-800 border border-gray-600 rounded px-2 py-1 text-xs text-gray-200 focus:outline-none focus:border-blue-500"
            />
          </div>
          <div>
            <label className="text-xs text-gray-500 block mb-1">Batch count</label>
            <input
              type="number"
              min={1}
              max={20}
              value={count}
              onChange={(e) => setCount(Math.max(1, parseInt(e.target.value, 10) || 1))}
              className="w-full bg-gray-800 border border-gray-600 rounded px-2 py-1 text-xs text-gray-200 focus:outline-none focus:border-blue-500"
            />
          </div>
        </div>
        <button
          onClick={handleProduce}
          disabled={producing}
          className="w-full px-4 py-2 rounded bg-blue-700 hover:bg-blue-600 active:bg-blue-800 text-blue-100 text-xs font-bold disabled:opacity-50 transition-colors"
        >
          {producing ? 'Producing…' : '→ Produce Order(s)'}
        </button>
      </section>

      <div className="border-t border-gray-800" />

      {/* Scenario 2: Consumer Count */}
      <section className="space-y-2">
        <div className="flex items-center justify-between">
          <div className="text-xs text-purple-400 font-bold uppercase tracking-wide">
            2 — Rebalancing
          </div>
          <span
            className={`text-xs px-1.5 py-0.5 rounded font-bold
              ${isRebalancing || groupState === 'REBALANCING'
                ? 'bg-yellow-900 text-yellow-300'
                : 'bg-green-900/50 text-green-400'}`}
          >
            {isRebalancing || groupState === 'REBALANCING' ? 'REBALANCING' : groupState || 'STABLE'}
          </span>
        </div>
        <div className="flex gap-2">
          {[1, 2, 3].map((c) => (
            <button
              key={c}
              onClick={() => handleConsumerCount(c)}
              className={`flex-1 py-1.5 rounded text-xs font-bold transition-colors
                ${consumerCount === c
                  ? 'bg-purple-700 text-purple-100'
                  : 'bg-gray-800 text-gray-400 hover:bg-gray-700'}`}
            >
              {c} {c === 1 ? 'Consumer' : 'Consumers'}
            </button>
          ))}
        </div>
        <p className="text-xs text-gray-600">
          Adding/removing consumers triggers a real partition rebalance in Kafka.
        </p>
      </section>

      <div className="border-t border-gray-800" />

      {/* Scenario 3: Slow Mode */}
      <section className="space-y-2">
        <div className="text-xs text-orange-400 font-bold uppercase tracking-wide">
          3 — Consumer Lag
        </div>
        <label className="flex items-center gap-2 cursor-pointer" onClick={() => handleSlowMode(!slowMode)}>
          <div
            className={`w-10 h-5 rounded-full transition-colors flex-shrink-0 relative
              ${slowMode ? 'bg-orange-500' : 'bg-gray-700'}`}
          >
            <div
              className={`absolute top-0.5 w-4 h-4 bg-white rounded-full transition-transform
                ${slowMode ? 'translate-x-5 left-0.5' : 'left-0.5'}`}
            />
          </div>
          <span className="text-xs text-gray-300 select-none">
            Slow consumer (2s delay per message)
            {slowMode && <span className="text-orange-400 ml-1">— lag building!</span>}
          </span>
        </label>
      </section>

      <div className="border-t border-gray-800" />

      {/* Scenario 4: Failure Rate */}
      <section className="space-y-2">
        <div className="text-xs text-red-400 font-bold uppercase tracking-wide">
          4 — Retry / Dead Letter Queue
        </div>
        <div className="flex justify-between text-xs mb-1">
          <span className="text-gray-400">Failure rate</span>
          <span className={`font-bold ${failureRate > 0.5 ? 'text-red-400' : failureRate > 0 ? 'text-yellow-400' : 'text-green-400'}`}>
            {Math.round(failureRate * 100)}%
          </span>
        </div>
        <input
          type="range"
          min={0}
          max={1}
          step={0.05}
          value={failureRate}
          onChange={(e) => handleFailureRate(parseFloat(e.target.value))}
          className="w-full accent-red-500"
        />
        <div className="flex justify-between text-xs text-gray-700">
          <span>0% (no failures)</span>
          <span>100% (all fail → DLT)</span>
        </div>
      </section>

      <div className="border-t border-gray-800" />

      {/* Scenario 5: Idempotent Producer */}
      <section className="space-y-2">
        <div className="text-xs text-teal-400 font-bold uppercase tracking-wide">
          5 — Idempotent Producer
        </div>
        <label className="flex items-center gap-2 cursor-pointer" onClick={() => handleIdempotentMode(!idempotentMode)}>
          <div
            className={`w-10 h-5 rounded-full transition-colors flex-shrink-0 relative
              ${idempotentMode ? 'bg-green-600' : 'bg-red-700'}`}
          >
            <div
              className={`absolute top-0.5 w-4 h-4 bg-white rounded-full transition-transform
                ${idempotentMode ? 'translate-x-5 left-0.5' : 'left-0.5'}`}
            />
          </div>
          <span className="text-xs text-gray-300 select-none">
            {idempotentMode
              ? <span className="text-green-400">ON — exactly-once guaranteed</span>
              : <span className="text-red-400">OFF — duplicates possible on retry</span>}
          </span>
        </label>
      </section>
    </div>
  )
}
