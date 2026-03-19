/** @type {import('tailwindcss').Config} */
export default {
  content: [
    "./index.html",
    "./src/**/*.{js,ts,jsx,tsx}",
  ],
  theme: {
    extend: {
      colors: {
        premium: {
          dark: '#0a0a0b',
          card: '#161618',
          accent: '#3b82f6', // Premium Blue
          success: '#10b981',
          danger: '#ef4444',
          warning: '#f59e0b',
        }
      },
      backgroundImage: {
        'gradient-premium': 'radial-gradient(circle at top left, #1d1d21 0%, #0a0a0b 100%)',
      }
    },
  },
  plugins: [],
}
