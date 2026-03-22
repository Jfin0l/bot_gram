module.exports = {
  apps: [
    {
      name: 'bot_gram',
      script: 'scripts/run_worker.py',
      interpreter: '/home/moneymaker/ProyectosPython/bot_gram/.venv/bin/python3',
      env: {
        PYTHONPATH: '/home/moneymaker/ProyectosPython/bot_gram'
      }
    },
    {
      name: 'api_gram',
      script: 'api/main.py',
      interpreter: '/home/moneymaker/ProyectosPython/bot_gram/.venv/bin/python3',
      env: {
        PYTHONPATH: '/home/moneymaker/ProyectosPython/bot_gram'
      }
    }
  ]
};
