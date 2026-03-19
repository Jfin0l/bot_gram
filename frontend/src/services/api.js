import axios from 'axios';

const API_BASE_URL = import.meta.env.VITE_API_URL || 'http://localhost:8000';

const api = axios.create({
  baseURL: API_BASE_URL,
  headers: {
    'Content-Type': 'application/json',
    'X-API-KEY': 'fastmoney_dashboard_v3',
  },
});

export const getMarketPulse = async () => {
  try {
    const response = await api.get('/api/v3/pulse');
    return response.data;
  } catch (error) {
    console.error('Error fetching market pulse:', error);
    throw error;
  }
};

export default api;
