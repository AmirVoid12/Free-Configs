"""Self-contained checks for transform.cleanliness_problem. Run: python3 scripts/test_rules.py"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import transform  # noqa: E402  (importing runs transform._self_check)
from nodes import parse_line  # noqa: E402

UUID = "11111111-2222-3333-4444-555555555555"
CASES = [
    (f"vless://{UUID}@example.com:443?security=tls&sni=example.com&type=ws&path=%2F#ok", None),
    (f"vless://{UUID}@example.com:443?security=tls&sni=example.com&allowInsecure=1#x", "insecure_flag"),
    (f"vless://{UUID}@127.0.0.1:443?security=tls&sni=example.com#x", "local_or_private_address"),
    (f"vless://{UUID}@192.168.1.5:443?security=tls&sni=example.com#x", "local_or_private_address"),
    ("vless://not-a-uuid@example.com:443?security=tls&sni=example.com#x", "invalid_uuid"),
    (f"vless://{UUID}@example.com:443?security=tls&sni=localhost#x", "local_or_private_sni"),
]


def main() -> int:
    passed = failed = 0
    for link, want in CASES:
        node = parse_line(link)
        got = transform.cleanliness_problem(node) if node else "unparsed"
        if got == want:
            passed += 1
        else:
            failed += 1
            print(f"FAIL want={want} got={got} link={link[:70]}")
    print(f"{passed}/{passed + failed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
