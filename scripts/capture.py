"""Capture the authenticated Airflow grid and graph after the scheduler finishes."""

import os
from pathlib import Path
from playwright.sync_api import sync_playwright

target = Path("docs/screenshots")
target.mkdir(parents=True, exist_ok=True)
with sync_playwright() as pw:
    browser = pw.chromium.launch(channel="chrome", args=["--no-sandbox"])
    page = browser.new_page(viewport={"width": 1500, "height": 880})
    page.goto("http://localhost:8080/login/")
    page.locator("#username").fill("admin")
    page.locator("#password").fill(os.environ["AIRFLOW_ADMIN_PASSWORD"])
    page.locator("input[type=submit],button[type=submit]").first.click()
    page.wait_for_url("**/home**")
    for tab in ["details", "graph"]:
        page.goto(
            f"http://localhost:8080/dags/weather_etl/grid?dag_run_id=verification-replay&tab={tab}"
        )
        page.get_by_text("load_and_verify", exact=True).first.wait_for(timeout=60000)
        if tab == "graph":
            page.locator(".react-flow__node").first.wait_for(timeout=45000)
        page.screenshot(path=str(target / f"{tab}.png"))
    browser.close()
