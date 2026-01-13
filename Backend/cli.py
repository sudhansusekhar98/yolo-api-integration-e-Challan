import argparse
import sys
import asyncio
import logging
from datetime import datetime
from pathlib import Path

# Import from core modules
from core.service import ViolationDetectionService, setup_logging
from config import config

logger = logging.getLogger(__name__)

async def run_cli(args):
    """Run CLI detection."""
    setup_logging(args.verbose)
    
    service_instance = ViolationDetectionService()
    
    try:
        logger.info("Starting CLI detection...")
        await service_instance.initialize()
        stats = await service_instance.run_detection()
        
        print("\n" + "="*60)
        print("VIOLATION DETECTION RESULTS")
        print("="*60)
        print(f"Total XML files found: {stats['total']}")
        print(f"Successfully processed: {stats['processed']}")
        print(f"Violations detected: {stats['violations']}")
        print(f"Errors: {stats['errors']}")
        print(f"Duration: {stats['duration_seconds']:.2f} seconds")
        print("="*60 + "\n")
        
        return 0 if stats['errors'] == 0 else 1
        
    except Exception as e:
        logger.error(f"CLI execution failed: {e}", exc_info=True)
        print(f"\n ERROR: {e}\n")
        return 1
    finally:
        await service_instance.cleanup()

def main():
    parser = argparse.ArgumentParser(
        description='Traffic Violation Detection System - CLI'
    )
    parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help='Enable verbose logging'
    )
    
    args = parser.parse_args()
    
    try:
        exit_code = asyncio.run(run_cli(args))
        sys.exit(exit_code)
    except KeyboardInterrupt:
        print("\n\n Interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\n Fatal error: {e}")
        sys.exit(1)

if __name__ == '__main__':
    main()