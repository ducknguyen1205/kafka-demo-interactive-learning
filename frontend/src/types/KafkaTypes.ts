export type EventType = 'PRODUCED' | 'CONSUMED' | 'FAILED' | 'DLT' | 'METRICS' | 'REBALANCE'

export interface KafkaEvent {
  type: EventType
  partition?: number
  offset?: number
  key?: string
  consumerGroup?: string
  consumerId?: string
  processingMs?: number
  attempt?: number
  error?: string
  nextRetryMs?: number
  originalPartition?: number
  originalOffset?: number
  lag?: Record<number, number>           // partition -> lag count
  assignments?: Record<string, number[]> // consumerId -> partition array
  groupState?: string
  rebalanceReason?: string
  data?: Order
}

export interface Order {
  orderId: string
  customerId: string
  product: string
  amount: number
  status: string
  createdAt: string
}

export interface ProduceRequest {
  customerId: string
  product: string
  amount: number
  count: number
}

export interface ScenarioControl {
  slowMode?: boolean
  failureRate?: number
  consumerCount?: number
  idempotentMode?: boolean
}
