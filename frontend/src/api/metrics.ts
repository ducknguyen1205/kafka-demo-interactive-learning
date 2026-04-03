import axios from 'axios'

const api = axios.create({ baseURL: '/api' })

// Metrics are primarily pushed via WebSocket (METRICS events every 2s).
// This module exists as a placeholder for any future REST fallback endpoints.
export const metricsApi = {
  health: () => api.get<{ status: string }>('/actuator/health'),
}
