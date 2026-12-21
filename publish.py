"""Публикация TG Digest на GitHub: python publish.py

1. При первом запуске создаёт публичный репозиторий burgerss365/tg-digest-addon (через gh).
2. Если код изменился, а версия в tg_digest/config.yaml осталась прежней — поднимает последнюю цифру версии.
3. Делает коммит и push в main. Home Assistant сам увидит новую версию.
"""
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO = "tg-digest-addon"
CONFIG = ROOT / "tg_digest" / "config.yaml"


def run(*args, check=True) -> str:
    r = subprocess.run(list(args), cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
    if check and r.returncode:
        sys.exit(f"✖ {' '.join(args)}\n{r.stdout}{r.stderr}")
    return r.stdout.strip()


def version() -> str:
    return re.search(r'^version:\s*"?([\d.]+)"?', CONFIG.read_text(encoding="utf-8"), re.M).group(1)


def bump(v: str) -> str:
    parts = v.split(".")
    parts[-1] = str(int(parts[-1]) + 1)
    new = ".".join(parts)
    text = CONFIG.read_text(encoding="utf-8")
    CONFIG.write_text(re.sub(r'^version:.*$', f'version: "{new}"', text, count=1, flags=re.M), encoding="utf-8")
    return new


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")
    if not (ROOT / ".git").exists():
        print("▶ git init")
        run("git", "init", "-b", "main")
    if not run("git", "remote", check=False):
        exists = subprocess.run(["gh", "repo", "view", REPO], cwd=ROOT, capture_output=True).returncode == 0
        if not exists:
            print(f"▶ создаю публичный репозиторий {REPO} на GitHub")
            run("gh", "repo", "create", REPO, "--public", "--description", "TG Digest — аддон Home Assistant")
        url = run("gh", "repo", "view", REPO, "--json", "url", "-q", ".url")
        run("git", "remote", "add", "origin", url + ".git")
        print(f"  {url}")

    remote_has_main = bool(run("git", "ls-remote", "--heads", "origin", "main", check=False))
    if remote_has_main:
        run("git", "fetch", "-q", "origin", "main")

    run("git", "add", "-A")
    if run("git", "status", "--porcelain"):
        # HA ставит обновление только при смене версии
        if remote_has_main:
            old = run("git", "show", "origin/main:tg_digest/config.yaml", check=False)
            m = re.search(r'^version:\s*"?([\d.]+)"?', old, re.M)
            if m and m.group(1) == version():
                print(f"▶ версия {version()} уже опубликована — поднимаю до {bump(version())}")
                run("git", "add", "-A")
        run("git", "commit", "-q", "-m", f"TG Digest {version()}")

    if not run("git", "rev-parse", "--verify", "-q", "HEAD", check=False):
        print("✔ изменений нет — публиковать нечего")
        return
    if remote_has_main:
        if subprocess.run(["git", "merge-base", "--is-ancestor", "origin/main", "HEAD"], cwd=ROOT).returncode:
            # на GitHub есть коммиты, которых нет здесь (например, README при создании репозитория)
            print("▶ объединяю с тем, что уже лежит на GitHub (при конфликте остаётся локальная версия)")
            run("git", "merge", "-q", "--no-edit", "--allow-unrelated-histories", "-X", "ours", "origin/main")
        if run("git", "rev-parse", "HEAD") == run("git", "rev-parse", "origin/main"):
            print("✔ изменений нет — публиковать нечего")
            return

    v = version()
    print(f"▶ git push (версия {v})")
    run("git", "push", "-u", "origin", "main")
    print(f"✔ опубликовано: TG Digest {v}. Home Assistant подхватит обновление сам "
          f"(или: Apps → App installieren → ⋮ → Nach Updates suchen).")


if __name__ == "__main__":
    main()
