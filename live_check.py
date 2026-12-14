"""Opt-in real Hindsight acceptance check using synthetic, disposable banks only."""

import argparse
import asyncio
import json
import os
import tempfile
from pathlib import Path
from uuid import uuid4

import httpx
from dotenv import dotenv_values
from mirror import Hindsight, Mirror


class Disconnectable(httpx.AsyncBaseTransport):
    def __init__(self):
        self.connected = True
        self.drop_next_retain_ack = False
        self.retain_dispatches = 0
        self.http = httpx.AsyncHTTPTransport(retries=0)

    async def handle_async_request(self, request):
        if not self.connected:
            raise httpx.ConnectError("simulated laptop disconnection", request=request)
        response = await self.http.handle_async_request(request)
        if request.method == "POST" and request.url.path.endswith("/memories"):
            self.retain_dispatches += 1
            if self.drop_next_retain_ack:
                self.drop_next_retain_ack = False
                await response.aread()
                await response.aclose()
                raise httpx.ReadTimeout("simulated lost acknowledgement", request=request)
        return response

    async def aclose(self):
        await self.http.aclose()


async def check(config: dict, exercise: bool):
    transport = Disconnectable()
    remote = Hindsight(
        config["HINDSIGHT_SERVER_URL"],
        config["HINDSIGHT_API_KEY"],
        transport,
        allow_lan_http=config.get("MIRROR_ALLOW_LAN_HTTP") == "1",
    )
    created = []
    cleanup_failures = []
    try:
        version = await remote.request("GET", "version")
        banks = await remote.request("GET", "v1/default/banks?limit=1")
        print(
            json.dumps(
                {
                    "api_version": version["api_version"],
                    "authenticated_bank_listing": "banks" in banks,
                }
            )
        )
        if not exercise:
            return
        # This prototype's retry strategy depends on the observed 1.3.2 contract.
        if version["api_version"] != "1.3.2":
            raise ValueError("Recheck operation-ID compatibility before exercising another version")
        suffix = uuid4().hex[:12]
        catalogue = {
            f"mirror-poc-{suffix}-a": "Synthetic acceptance bank A",
            f"mirror-poc-{suffix}-b": "Synthetic acceptance bank B",
        }
        for bank in catalogue:
            await remote.request("PUT", f"v1/default/banks/{bank}", {"name": catalogue[bank]})
            created.append(bank)
        stamp = "2026-11-01T09:15:00+00:00"
        with tempfile.TemporaryDirectory(prefix="hindsight-live-poc-") as directory:
            mirror = Mirror(Path(directory) / "state/mirror.sqlite", catalogue, remote)
            transport.connected = False
            for number, bank in enumerate(catalogue):
                mirror.retain(
                    bank,
                    f"The synthetic {suffix} team chose the portable mirror architecture.",
                    stamp,
                    f"live-{suffix}-{number}",
                )
                result = await mirror.recall(bank, "portable")
                if len(result["results"]) != 1 or result["mode"] != "offline_or_unavailable":
                    raise AssertionError("Offline save/recall failed")
            transport.connected = True
            for _ in range(30):
                await mirror.sync()
                if mirror.status()["writes"] == {"delivered": 2} and all(
                    bank["local_count"] > 0 for bank in mirror.list_banks()
                ):
                    break
                await asyncio.sleep(2)
            else:
                raise AssertionError(
                    "Central processing/readback did not complete within the test window"
                )
            transport.connected = False
            for bank in catalogue:
                result = await mirror.recall(bank, "portable")
                facts = [row for row in result["results"] if row["source"] == "mirror"]
                if not facts or any(row["mentioned_at"] != stamp for row in facts):
                    raise AssertionError("Central mention time differs from original capture time")
            transport.connected = True
            first_bank = next(iter(catalogue))
            online = await mirror.recall(first_bank, "portable")
            if online["mode"] != "online" or not online["results"]:
                raise AssertionError("Real central recall failed")
            dispatches = transport.retain_dispatches
            transport.drop_next_retain_ack = True
            mirror.retain(
                first_bank,
                f"The synthetic {suffix} team tested lost acknowledgement recovery.",
                stamp,
                f"lost-ack-{suffix}",
            )
            await mirror.sync()
            if mirror.status()["writes"].get("uncertain") != 1:
                raise AssertionError("Lost acknowledgement was not retained as uncertain")
            mirror = Mirror(Path(directory) / "state/mirror.sqlite", catalogue, remote)
            for _ in range(30):
                await mirror.sync()
                if mirror.status()["writes"] == {"delivered": 3}:
                    break
                await asyncio.sleep(2)
            else:
                raise AssertionError("Interrupted delivery did not recover")
            if transport.retain_dispatches != dispatches + 1:
                raise AssertionError("Lost acknowledgement caused another retain submission")
            print(
                json.dumps(
                    {
                        "synthetic_banks": 2,
                        "offline_recall_after_sync": "passed",
                        "mentioned_at_preservation": "passed",
                        "delivery": "completed",
                        "online_central_recall": "passed",
                        "lost_acknowledgement_restart_recovery": "passed_without_resubmission",
                    }
                )
            )
    finally:
        transport.connected = True
        for bank in created:
            try:
                await remote.request("DELETE", f"v1/default/banks/{bank}")
                remaining = await remote.request("GET", f"v1/default/banks?limit=1000&q={bank}")
                if any(item["bank_id"] == bank for item in remaining["banks"]):
                    raise AssertionError("Synthetic bank still listed after deletion")
            except Exception:
                # Report exact synthetic cleanup targets, never remote payloads or credentials.
                cleanup_failures.append(bank)
                print(json.dumps({"cleanup_required": bank}))
        await remote.client.aclose()
        if cleanup_failures:
            raise RuntimeError("Synthetic bank cleanup not confirmed")
        if created:
            print(json.dumps({"synthetic_banks_deleted_and_verified": len(created)}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument(
        "--exercise", action="store_true", help="Create and remove two synthetic banks"
    )
    args = parser.parse_args()
    if args.env_file.stat().st_mode & 0o077:
        raise SystemExit("Private dotenv file must have mode 0600")
    config = dict(dotenv_values(args.env_file))
    if not config.get("HINDSIGHT_SERVER_URL") or not config.get("HINDSIGHT_API_KEY"):
        raise SystemExit("Supply both URL and key in the private dotenv file")
    try:
        asyncio.run(check(config, args.exercise))
    except Exception as exc:
        raise SystemExit(
            f"Live check failed ({type(exc).__name__}); no sensitive response printed"
        ) from None


if __name__ == "__main__":
    os.umask(0o077)
    main()
