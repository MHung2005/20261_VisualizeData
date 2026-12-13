''' rollback ve 31/3/2018 '''
powershell -ExecutionPolicy Bypass -File ".\run_full_pipeline.ps1" -Fresh -SkipInfra -Until 2018-04-01


''' update theo thoi gian '''
cd hosting_server
docker compose --profile sim run -d --name sim-live simulator python run.py live --speed 1440