import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = ROOT / ".env"

if len(sys.argv) < 2 or not sys.argv[1].strip():
    print("ERROR: password is required")
    sys.exit(1)

new_password = sys.argv[1].strip()
if len(new_password) < 6:
    print("ERROR: password must be at least 6 characters")
    sys.exit(1)

if not ENV_PATH.exists():
    print("ERROR: .env not found. Run install first.")
    sys.exit(1)

lines = ENV_PATH.read_text(encoding="utf-8", errors="ignore").splitlines()
updated = False
out = []
for line in lines:
    if line.startswith("ADMIN_PASSWORD="):
        out.append("ADMIN_PASSWORD=" + new_password)
        updated = True
    else:
        out.append(line)
if not updated:
    out.append("ADMIN_PASSWORD=" + new_password)
ENV_PATH.write_text("\n".join(out) + "\n", encoding="utf-8")
print("ADMIN_PASSWORD=" + new_password)
