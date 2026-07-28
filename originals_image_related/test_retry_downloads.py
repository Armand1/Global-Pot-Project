#!/usr/bin/env python3
"""
Test retry downloads for "failed" Met images with longer timeouts.
"""

import requests
import time
from pathlib import Path

# Test a few of the "failed" URLs with more patience
test_failures = [
    ("met_257692", "https://images.metmuseum.org/CRDImages/gr/original/DP-19164-001.jpg"),
    ("met_240450", "https://images.metmuseum.org/CRDImages/gr/original/56209.jpg"),
    ("met_553131", "https://images.metmuseum.org/CRDImages/eg/original/DP-24755-002.jpg"),
    ("met_251022", "https://images.metmuseum.org/CRDImages/gr/original/DP-19157-001.jpg"),
    ("met_46070", "https://images.metmuseum.org/CRDImages/as/original/20860.jpg")
]

def patient_download(gpp_no, url, max_timeout=120):
    """Try downloading with increasing timeouts and retries."""
    timeouts = [30, 60, 120]  # Progressive timeout increases

    for attempt, timeout in enumerate(timeouts, 1):
        print(f"  Attempt {attempt}/{len(timeouts)}: timeout={timeout}s")

        try:
            start_time = time.time()
            response = requests.get(url, timeout=timeout, stream=True)

            if response.status_code == 200:
                # Get file size from headers if available
                content_length = response.headers.get('Content-Length')
                if content_length:
                    size_mb = int(content_length) / (1024 * 1024)
                    print(f"    ✅ SUCCESS! Size: {size_mb:.1f}MB")
                else:
                    print(f"    ✅ SUCCESS! (size unknown)")

                elapsed = time.time() - start_time
                print(f"    Response time: {elapsed:.1f}s")
                return True

            else:
                print(f"    ❌ HTTP {response.status_code}")

        except requests.exceptions.Timeout:
            elapsed = time.time() - start_time
            print(f"    ⏱️  Timeout after {elapsed:.1f}s")

        except requests.exceptions.RequestException as e:
            print(f"    ❌ Error: {e}")

        # Wait before retry
        if attempt < len(timeouts):
            time.sleep(5)

    return False

def main():
    print("Testing 'failed' downloads with longer timeouts...")
    print("=" * 50)

    success_count = 0

    for gpp_no, url in test_failures:
        print(f"\nTesting {gpp_no}:")
        print(f"URL: {url}")

        if patient_download(gpp_no, url):
            success_count += 1

        time.sleep(3)  # Pause between tests

    print(f"\n" + "=" * 50)
    print(f"Results: {success_count}/{len(test_failures)} recovered with patience")

    if success_count > 0:
        print("✅ Confirmed: Some 'failures' were timeout issues!")
        print("Recommendation: Update download script with longer timeouts")
    else:
        print("❌ All still fail - likely genuine 404s or server issues")

if __name__ == '__main__':
    main()