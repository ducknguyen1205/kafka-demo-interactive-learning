import axios from 'axios'
import type { Order, ProduceRequest, ScenarioControl } from '../types/KafkaTypes'

const api = axios.create({ baseURL: '/api' })

export const orderApi = {
  produce: (request: ProduceRequest) =>
    api.post<void>('/orders/produce', request),

  control: (control: ScenarioControl) =>
    api.post<void>('/orders/control', control),

  replayDlt: (order: Order) =>
    api.post<void>('/metrics/replay-dlt', order),
}
