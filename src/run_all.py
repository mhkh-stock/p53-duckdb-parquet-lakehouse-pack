"""Rebuild everything: SAMPLE data -> lake -> gold -> exports -> checks.

  python3 src/run_all.py                  full rebuild + checks
  python3 src/run_all.py --skip-generate  client mode: pipeline on the
                                          raw files already in data/raw
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import pipeline
from benchmark import run_benchmark
from pipeline import LAKE, OUT, lake_manifest


def main():
    if "--skip-generate" not in sys.argv:
        import generate_data
        generate_data.main()
    stats = pipeline.run_pipeline()
    stats["benchmark"] = run_benchmark()
    stats["lake_files"] = lake_manifest()
    stats["sample"] = ("Bahawalpur Home & Kitchen Wholesale (fictional), "
                       "synthetic data, seed 53")
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "lakehouse_summary.json").write_text(json.dumps(stats, indent=1))
    import build_charts, build_report, build_workbook
    build_charts.build_charts()
    build_workbook.build_workbook()
    build_report.build_report()
    print(f"bronze={stats['bronze_rows']} silver={stats['silver_rows']} "
          f"quarantined={stats['quarantined_rows']} "
          f"revenue_pkr={stats['silver_revenue_pkr']:,.0f}")
    import checks
    return checks.main()


if __name__ == "__main__":
    sys.exit(main())
