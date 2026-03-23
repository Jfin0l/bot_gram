module.exports = {
  apps: [
    {
      name: 'bot_gram',
      script: 'scripts/run_bot.py',
      interpreter: './.venv/bin/python3',
      env: {
        PYTHONPATH: '.'
      }
    },
    {
      name: 'api_gram',
      script: 'api/main.py',
      interpreter: './.venv/bin/python3',
      env: {
        PYTHONPATH: '.'
      }
    }
  ]
};
