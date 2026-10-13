"""Capture installed versions after successful dependency verification."""
import subprocess
import sys
from pathlib import Path

subprocess.run([sys.executable, '-m', 'pip', 'check'], check=True)
snapshot = subprocess.check_output([sys.executable, '-m', 'pip', 'freeze'], text=True)
destination = Path(__file__).resolve().parent / 'requirements-lock.txt'
destination.write_text(snapshot, encoding='utf-8')
print('Saved requirements-lock.txt')
