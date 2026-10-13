# Python development on Windows

The project virtual environment uses Python 3.12 at `D:\PTDLL\.venv`.
In VS Code, open `D:\PTDLL`, choose **Python: Select Interpreter**, and select
`D:\PTDLL\.venv\Scripts\python.exe`. Use that interpreter for notebooks too.

Run checks from PowerShell without activating the environment:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe check_environment.py
.\.venv\Scripts\python.exe -m pip check
```

Recreate the Windows environment from the installed version snapshot:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
```

Use Python 3.12 for the recreation command. A Windows virtual environment
cannot be used by Ubuntu; create a separate Linux virtual environment if
moving Python execution into WSL. The lock file is a Windows snapshot.

Add these entries to the local `.env` when the source API keys are available:

```dotenv
FIRMS_MAP_KEY=
OPENAQ_API_KEY=
```

Keep the real keys out of source control. The environment check reports only
whether keys exist and never prints their values.

The current core stack supports batch development. MongoDB is available through
the `full` Compose profile; Spark and Sedona have not yet been installed.
