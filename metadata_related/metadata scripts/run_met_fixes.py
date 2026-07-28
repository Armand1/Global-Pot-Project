#!/usr/bin/env python3
"""
Met Museum Fix Runner

Convenience script to run both Met Museum fixes:
1. Date range corrections for all Met items
2. Download missing images for 88 items

Usage:
  python run_met_fixes.py dates    # Fix date ranges only
  python run_met_fixes.py images   # Download missing images only
  python run_met_fixes.py both     # Run both fixes
"""

import sys
import subprocess
from pathlib import Path

def run_script(script_name):
    """Run a Python script and return success status."""
    script_path = Path(__file__).parent / script_name

    if not script_path.exists():
        print(f"ERROR: Script not found: {script_path}")
        return False

    print(f"\n{'='*50}")
    print(f"Running {script_name}")
    print(f"{'='*50}")

    try:
        result = subprocess.run([sys.executable, str(script_path)], check=True)
        return True
    except subprocess.CalledProcessError as e:
        print(f"ERROR: Script failed with exit code {e.returncode}")
        return False
    except KeyboardInterrupt:
        print(f"\nInterrupted by user")
        return False

def main():
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(1)

    mode = sys.argv[1].lower()

    if mode == 'dates':
        success = run_script('met_date_fixer.py')

    elif mode == 'images':
        success = run_script('met_missing_images.py')

    elif mode == 'both':
        print("Running both Met Museum fixes...")

        # Run date fixer first
        success1 = run_script('met_date_fixer.py')
        if not success1:
            print("Date fixer failed, skipping image download")
            sys.exit(1)

        # Then download images
        success2 = run_script('met_missing_images.py')
        success = success1 and success2

    else:
        print(f"ERROR: Unknown mode '{mode}'")
        print("Use: dates, images, or both")
        sys.exit(1)

    if success:
        print(f"\n✅ All operations completed successfully!")
    else:
        print(f"\n❌ Some operations failed. Check logs for details.")
        sys.exit(1)

if __name__ == '__main__':
    main()