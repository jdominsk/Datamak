import json
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from datamak_lite.core.repository import LiteRepository
from datamak_lite.core.user_config import save_user_index
from datamak_lite.menubar.run_review import save_pool_review, save_run_review
from datamak_lite.menubar.snapshot import (
    ReadOnlyRepository, campaign_details, local_snapshot, object_json, review_version, run_presentation, run_state,
)


class CompletedCampaignTests(unittest.TestCase):
    def test_campaign_rollup_counts_explicitly_resolved_runs_without_changing_status(self):
        with TemporaryDirectory() as temp:
            database = Path(temp) / "campaign.sqlite"
            entries = {
                "success": ("SUCCESS", {}),
                "failure": ("CRASHED", {"status_disposition": "accepted_failure"}),
                "deferred": ("PENDING", {"status_disposition": "put_aside"}),
            }
            with LiteRepository(database) as repo:
                repo.upsert_entity(uid="campaign", type="campaign", name="Campaign")
                for uid, (status, metadata) in entries.items():
                    repo.upsert_entity(uid=uid, type="simulation", name=uid, status=status, metadata=metadata)
                    repo.add_relation(source_uid=uid, relation_type="member_of", target_uid="campaign")

            def snapshot():
                with ReadOnlyRepository(database) as repo:
                    rows = repo.list_entities(campaign_uid="campaign")
                    metadata = {row["id"]: object_json(row["metadata_json"]) for row in rows}
                    view, _ = campaign_details({"uid": "campaign"}, rows, metadata, datetime.now(timezone.utc), repo)
                    return view

            view = snapshot()
            self.assertEqual(("completed", 3, 0), (view["state"], view["completed"], view["attention"]))
            runs = {run["uid"]: run for run in view["simulations"]}
            self.assertEqual(("CRASHED", "completed", "accepted_failure"),
                             tuple(runs["failure"][key] for key in ("status", "state", "disposition")))
            self.assertEqual("attention", run_state(runs["failure"]["status"]))

            with LiteRepository(database) as repo:
                repo.upsert_entity(uid="failure", type="simulation", name="failure", status="CRASHED")
                repo.upsert_entity(uid="deferred", type="simulation", name="deferred", status="queued_from_pbs",
                                   metadata={"status_disposition": "put_aside"})
            view = snapshot()
            self.assertEqual(("pending", 1, 1, 1),
                             (view["state"], view["completed"], view["pending"], view["attention"]))


class SimulationReviewTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.database = Path(temp.name) / "campaign.sqlite"
        self.config = Path(temp.name) / "config"
        self.now = datetime.now(timezone.utc).replace(microsecond=0)
        self.old = (self.now - timedelta(days=2)).isoformat()
        save_user_index({"schema_version": 1, "campaigns": [
            {"uid": "campaign", "database": str(self.database)},
        ]}, self.config)

        with LiteRepository(self.database) as repo:
            for uid in ("campaign", "neighbor"):
                repo.upsert_entity(uid=uid, type="campaign", name=uid)
            cases = {
                "failed": ("CRASHED", {}, "campaign"),
                "stale": ("queued_from_pbs", {"machine": "Polaris", "pbs_job_id": "123.test",
                                            "checked_at": self.old}, "campaign"),
                "success": ("SUCCESS", {}, "campaign"),
                "neighbor_run": ("CRASHED", {}, "neighbor"),
            }
            for uid, (status, metadata, campaign) in cases.items():
                repo.upsert_entity(uid=uid, type="simulation", name=uid, status=status,
                                   metadata={**metadata, "source": "fixture"})
                repo.add_relation(source_uid=uid, relation_type="member_of", target_uid=campaign)

    def row(self, uid):
        with ReadOnlyRepository(self.database.resolve()) as repo:
            return repo.get_entity(uid)

    def save(self, uid, decision, *, version=None):
        save_run_review("campaign", uid, str(self.database), version or review_version(self.row(uid)),
                        decision, "Old debug attempt", config_dir=self.config)

    def snapshot(self):
        with ReadOnlyRepository(self.database.resolve()) as repo:
            rows = repo.list_entities(campaign_uid="campaign")
            info = {row["id"]: object_json(row["metadata_json"]) for row in rows}
            return campaign_details({"uid": "campaign"}, rows, info, self.now, repo)

    def test_dismissal_keeps_status_and_reopen_restores_review(self):
        before = self.row("failed")
        self.save("failed", "accepted_failure")
        after = self.row("failed")
        self.assertEqual((before["status"], before["updated_at"]), (after["status"], after["updated_at"]))
        campaign, _ = self.snapshot()
        self.assertEqual((1, 1, 0), (campaign["successful"], campaign["dismissed"], campaign["attention"]))
        failed = next(item for item in campaign["simulations"] if item["uid"] == "failed")
        self.assertEqual("Old debug attempt", failed["review_note"])
        self.assertTrue(failed["can_reopen"])
        self.save("failed", "reopen")
        campaign, _ = self.snapshot()
        self.assertEqual((1, 0, 1), (campaign["successful"], campaign["dismissed"], campaign["attention"]))
        self.assertEqual("fixture", object_json(self.row("failed")["metadata_json"])["source"])

    def test_stale_activity_dismissal_and_new_scheduler_evidence(self):
        campaign, _ = self.snapshot()
        self.assertEqual((1, 1), (campaign["stale"], campaign["pending"]))
        self.save("stale", "put_aside")
        self.save("failed", "accepted_failure")
        campaign, alert = self.snapshot()
        self.assertEqual(("completed", 1, 2, 0), (campaign["state"], campaign["successful"],
                                                    campaign["dismissed"], campaign["stale"]))
        self.assertIsNone(alert)
        self.assertEqual("completed", local_snapshot(self.now, self.config)["campaigns"][0]["state"])
        row = self.row("stale")
        metadata = object_json(row["metadata_json"])
        self.assertEqual("queued_from_pbs", row["status"])
        self.assertEqual(("pending", None), run_presentation(row["status"], {
            **metadata, "checked_at": (self.now + timedelta(minutes=1)).isoformat(),
        }))
        self.assertEqual(("pending", None), run_presentation(row["status"], {**metadata, "pbs_job_id": "999.test"}))

    def test_rejects_scope_mismatch_changed_rows_and_fresh_active_status(self):
        with self.assertRaisesRegex(ValueError, "changed"):
            self.save("neighbor_run", "put_aside")
        with self.assertRaisesRegex(ValueError, "changed"):
            self.save("failed", "put_aside", version="stale")
        with self.assertRaisesRegex(ValueError, "already completed"):
            self.save("success", "put_aside")
        with LiteRepository(self.database) as repo:
            row = repo.get_entity("stale")
            metadata = object_json(row["metadata_json"])
            metadata["checked_at"] = self.now.isoformat()
            with repo.conn:
                repo.conn.execute("UPDATE entity SET metadata_json = ? WHERE uid = 'stale'", (json.dumps(metadata),))
        with self.assertRaisesRegex(ValueError, "current recorded activity"):
            self.save("stale", "put_aside")

    def make_shared_pool(self):
        with LiteRepository(self.database) as repo:
            repo.upsert_entity(uid="pool", type="simulation_pool", name="Shear scan",
                               description="Compare three shear values.", metadata={"code": "GX"})
            for campaign in ("campaign", "neighbor"):
                repo.add_relation(source_uid="pool", relation_type="member_of", target_uid=campaign)
            repo.upsert_entity(uid="active", type="simulation", name="Active", status="RUNNING",
                               metadata={"machine": "Perlmutter", "checked_at": self.now.isoformat()})
            repo.add_relation(source_uid="active", relation_type="member_of", target_uid="campaign")
            repo.upsert_entity(uid="individual", type="simulation", name="Individual", status="CRASHED")
            repo.add_relation(source_uid="individual", relation_type="member_of", target_uid="campaign")
            for uid in ("failed", "stale", "success", "active", "neighbor_run"):
                repo.add_relation(source_uid=uid, relation_type="member_of", target_uid="pool")

    def test_pool_groups_and_dismissal_use_campaign_membership(self):
        self.make_shared_pool()
        campaign, _ = self.snapshot()
        group, = campaign["pool_groups"]
        self.assertEqual("Compare three shear values.", group["goal"])
        self.assertEqual({"failed", "stale", "active", "success"}, set(group["member_uids"]))
        self.assertEqual({"individual"}, {run["uid"] for run in campaign["simulations"]} - set(group["member_uids"]))
        count = save_pool_review("campaign", "pool", str(self.database), group["review_version"],
                                 "put_aside", "Close old scan attempts", config_dir=self.config)
        self.assertEqual(2, count)
        for uid, expected in (("failed", "CRASHED"), ("stale", "queued_from_pbs")):
            row = self.row(uid)
            self.assertEqual(expected, row["status"])
            self.assertEqual("put_aside", object_json(row["metadata_json"])["status_disposition"])
        for uid in ("active", "success", "individual", "neighbor_run", "pool"):
            self.assertNotIn("status_disposition", object_json(self.row(uid)["metadata_json"]))
        campaign, _ = self.snapshot()
        self.assertEqual((1, 2), (campaign["successful"], campaign["dismissed"]))

    def test_pool_dismissal_rejects_a_membership_change_atomically(self):
        self.make_shared_pool()
        campaign, _ = self.snapshot()
        group, = campaign["pool_groups"]
        with LiteRepository(self.database) as repo:
            repo.add_relation(source_uid="individual", relation_type="member_of", target_uid="pool")
        with self.assertRaisesRegex(ValueError, "membership or status changed"):
            save_pool_review("campaign", "pool", str(self.database), group["review_version"],
                             "put_aside", "", config_dir=self.config)
        for uid in ("failed", "stale", "individual"):
            self.assertNotIn("status_disposition", object_json(self.row(uid)["metadata_json"]))
