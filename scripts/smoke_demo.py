"""HTTP healthcheck for Streamlit dashboard after starting Docker Compose demo."""
import argparse
import time
from urllib.error import URLError
from urllib.request import urlopen


def check(url='http://127.0.0.1:8501/_stcore/health', attempts=30, delay=2.0):
    if attempts < 1:
        raise ValueError('attempts >= 1')
    last = None
    for attempt in range(1, attempts + 1):
        try:
            with urlopen(url, timeout=4) as response:
                if response.status == 200:
                    print('AeroGuard Streamlit: healthy; check', attempt)
                    return True
                last = f'HTTP {response.status}'
        except (OSError, URLError) as exc:
            last = str(exc)
        if attempt < attempts:
            time.sleep(delay)
    raise SystemExit(f'HTTP smoke test failed after {attempts} checks: {last}')


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--url', default='http://127.0.0.1:8501/_stcore/health')
    p.add_argument('--attempts', type=int, default=30)
    args = p.parse_args()
    check(args.url, args.attempts)


if __name__ == '__main__':
    main()
