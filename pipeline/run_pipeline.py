import subprocess
import sys
from pathlib import Path

STEPS = ["silver.py", "gold.py", "ai_themes.py"]

if __name__ == "__main__":
    here = Path(__file__).parent
    for step in STEPS:
        print(f"\n===== Running {step} =====")
        result = subprocess.run([sys.executable, step], cwd=here)
        if result.returncode != 0:
            sys.exit(f"Pipeline FAILED at {step}")
    print("\nPipeline finished: silver and gold are up to date in the lake.")