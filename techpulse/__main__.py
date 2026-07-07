"""TechPulse CLI 入口。"""

from __future__ import annotations

from techpulse.bootstrap import initialize_application


def main() -> None:
    initialize_application()
    print("TechPulse cold start complete.")


if __name__ == "__main__":
    main()
