"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app import dispatch_feature
from app.dispatch_feature import (
    Delivery,
    GrantIssue,
    Lease,
    Receipt,
    acknowledge,
    claim,
    enqueue,
    issue_grant,
    job_leases,
    jobs,
    responsibilities,
    revoke_grant,
)
from app.intake_fields import PAYLOADS
from fastapi import HTTPException
from pydantic import ValidationError


class DispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()


class ProxyClaimTests(unittest.TestCase):
    """代领授权与换班租约：对应 N12 值班节点在授权期内替 N1 领取的场景。"""

    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )
        self.clock = self.enterContext(
            patch.object(dispatch_feature, "now", return_value=1000.0)
        )

    def test_n12_claims_before_deadline_n1_cannot_get_second_lease(self):
        credential = self._credential("G-A", "N12", expires_at=1060.0)
        delivery = enqueue(
            Delivery(reference="RADIO-12", message="末班投递", consumer_group="G-A")
        )

        # 11:59 值班节点 N12 凭代领授权领取（回应迟到，但租约已落库）。
        self.clock.return_value = 1000.0
        first = claim(
            Lease(
                worker="N12",
                credential=credential,
                consumer_group="G-A",
                idempotency_key="req-001",
            )
        )
        self.assertEqual(first["id"], delivery["id"])
        self.assertEqual(first["worker"], "N12")
        # 责任节点保留为原节点 N1，租约 60 秒后到期（1000 -> 1060）。
        self.assertEqual(first["lease_owner"], "N1")
        self.assertEqual(first["state"], "执行中")
        self.assertEqual(first["expires"], 1060.0)

        # 同一请求再试一次：相同 idempotency_key 原样返回，不发第二份。
        retry = claim(
            Lease(
                worker="N12",
                credential=credential,
                job_id=delivery["id"],
                idempotency_key="req-001",
            )
        )
        self.assertEqual(retry["token"], first["token"])
        again = claim(
            Lease(
                worker="N12",
                credential=credential,
                job_id=delivery["id"],
                idempotency_key="req-001",
            )
        )
        self.assertEqual(again["lease_id"], retry["lease_id"])
        self.assertEqual(len(job_leases(delivery["id"])), 1)

        # 12:00 原节点 N1 回来申请领相同投递：旧租约仍在有效期，被冲突拦下。
        self.clock.return_value = 1060.0
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="N1", job_id=delivery["id"]))
        self.assertEqual(error.exception.status_code, 409)

        # 同一时刻 N12 的迟到回应重试，也拿不到第二份（即使授权恰在 1060 到期）。
        with self.assertRaises(HTTPException) as late:
            claim(Lease(worker="N12", credential=credential, job_id=delivery["id"]))
        self.assertEqual(late.exception.status_code, 409)

        # 原组 G-A 只有一笔有效租约；责任节点仍可回查到这笔投递。
        mine = responsibilities("N1")
        self.assertEqual(len(mine), 1)
        self.assertEqual(mine[0]["id"], delivery["id"])
        self.assertEqual(mine[0]["state"], "执行中")
        self.assertEqual(mine[0]["lease_owner"], "N1")

    def test_credential_required_for_non_member_and_expires_at_deadline(self):
        credential = self._credential("G-A", "N12", expires_at=1060.0)
        enqueue(Delivery(reference="RADIO-13", message="另一组投递", consumer_group="G-B"))
        enqueue(Delivery(reference="RADIO-14", message="本组投递", consumer_group="G-A"))

        # 无凭证且不在消费组 -> 403，而不是把投递发出去。
        with self.assertRaises(HTTPException) as no_cred:
            claim(Lease(worker="N13", consumer_group="G-B"))
        self.assertEqual(no_cred.exception.status_code, 403)

        # G-A 的授权不能用于 G-B 的投递：授权只覆盖指定组。
        with self.assertRaises(HTTPException) as cross:
            claim(Lease(worker="N12", credential=credential, job_id=1))
        self.assertEqual(cross.exception.status_code, 403)

        # 授权到期后不再具备代领资格，也不能被当作普通成员的长期权限。
        self.clock.return_value = 1060.0
        with self.assertRaises(HTTPException) as expired:
            claim(Lease(worker="N12", credential=credential, consumer_group="G-A"))
        self.assertEqual(expired.exception.status_code, 403)

    def test_grant_scoped_to_named_worker_and_revocable(self):
        credential = self._credential("G-A", "N12")
        enqueue(Delivery(reference="RADIO-15", message="待撤销", consumer_group="G-A"))

        # 凭证只签发给 N12，其他节点出示同样被拒。
        with self.assertRaises(HTTPException) as wrong_worker:
            claim(Lease(worker="N99", credential=credential, consumer_group="G-A"))
        self.assertEqual(wrong_worker.exception.status_code, 403)

        revoked = revoke_grant(credential)
        self.assertEqual(revoked["state"], "已撤销")
        with self.assertRaises(HTTPException) as gone:
            claim(Lease(worker="N12", credential=credential, consumer_group="G-A"))
        self.assertEqual(gone.exception.status_code, 403)

        with self.assertRaises(HTTPException) as missing:
            claim(Lease(worker="N12", credential="GRANT-nope", consumer_group="G-A"))
        self.assertEqual(missing.exception.status_code, 403)

    def test_audit_trail_keeps_responsibility_and_only_owner_can_ack(self):
        credential = self._credential("G-A", "N12")
        delivery = enqueue(
            Delivery(reference="RADIO-16", message="回执核对", consumer_group="G-A")
        )
        lease = claim(Lease(worker="N12", credential=credential, consumer_group="G-A"))

        # 非持有者的 token 不能完成回执。
        with self.assertRaises(HTTPException) as bad_token:
            acknowledge(delivery["id"], Receipt(token="forged"))
        self.assertEqual(bad_token.exception.status_code, 409)

        # 持有效 token 的代领人 N12 完成回执，审计链保留责任节点 N1。
        acknowledge(delivery["id"], Receipt(token=lease["token"]))
        trail = job_leases(delivery["id"])
        self.assertEqual(len(trail), 1)
        self.assertEqual(trail[0]["worker"], "N12")
        self.assertEqual(trail[0]["lease_owner"], "N1")
        self.assertEqual(trail[0]["credential"], credential)
        self.assertEqual(trail[0]["state"], "已完成")
        self.assertNotIn("token", trail[0])

        # 完成后不能再领出第二份租约。
        with self.assertRaises(HTTPException) as done:
            claim(Lease(worker="N12", credential=credential, job_id=delivery["id"]))
        self.assertEqual(done.exception.status_code, 409)

    def test_group_member_without_credential_can_claim_and_expiry_allows_reclaim(self):
        enqueue(Delivery(reference="RADIO-17", message="在册成员投递", consumer_group="G-A"))
        members = {"N1"}
        with patch.object(dispatch_feature, "group_members", return_value=members):
            lease = claim(Lease(worker="N1", consumer_group="G-A"))
            self.assertEqual(lease["lease_owner"], "N1")
            self.assertIsNone(lease["credential"])

            # 租约未到期，同组其他成员也不能再领。
            with self.assertRaises(HTTPException) as busy:
                claim(Lease(worker="N2", consumer_group="G-A"))
            self.assertEqual(busy.exception.status_code, 409)

        # 租约到期后原节点可重新办理，旧租约保留为已过期，仍只有一笔有效租约。
        self.clock.return_value = 1061.0
        with patch.object(dispatch_feature, "group_members", return_value=members):
            renewed = claim(Lease(worker="N1", job_id=1))
        self.assertEqual(renewed["state"], "执行中")
        trail = job_leases(1)
        self.assertEqual(len(trail), 2)
        self.assertEqual(trail[0]["state"], "已过期")
        self.assertEqual(trail[1]["state"], "执行中")

    def test_expired_lease_ack_rejected_but_reclaimed_lease_works(self):
        credential = self._credential("G-A", "N12", expires_at=2000.0)
        delivery = enqueue(
            Delivery(reference="RADIO-18", message="过期重领", consumer_group="G-A")
        )
        lease = claim(Lease(worker="N12", credential=credential, consumer_group="G-A"))

        self.clock.return_value = 1061.0
        with self.assertRaises(HTTPException) as stale:
            acknowledge(delivery["id"], Receipt(token=lease["token"]))
        self.assertEqual(stale.exception.status_code, 409)

        renewed = claim(Lease(worker="N12", credential=credential, job_id=delivery["id"]))
        self.assertNotEqual(renewed["token"], lease["token"])
        acknowledge(delivery["id"], Receipt(token=renewed["token"]))
        self.assertEqual(jobs()[0]["state"], "已完成")

    def test_grant_cannot_reach_ungrouped_delivery_and_issue_validation(self):
        credential = self._credential("G-A", "N12")
        enqueue(Delivery(reference="RADIO-19", message="无组投递"))

        with self.assertRaises(HTTPException) as scoped:
            claim(Lease(worker="N12", credential=credential))
        self.assertEqual(scoped.exception.status_code, 403)

        with self.assertRaises(HTTPException) as bad_time:
            issue_grant(
                GrantIssue(
                    consumer_group="G-A",
                    worker="N12",
                    expires_at=900.0,
                )
            )
        self.assertEqual(bad_time.exception.status_code, 422)

    def test_idempotency_key_cannot_be_shared_between_workers(self):
        credential = self._credential("G-A", "N12")
        enqueue(Delivery(reference="RADIO-20", message="编号独占", consumer_group="G-A"))
        claim(
            Lease(
                worker="N12",
                credential=credential,
                consumer_group="G-A",
                idempotency_key="shared-key",
            )
        )
        with self.assertRaises(HTTPException) as clash:
            claim(Lease(worker="N1", job_id=1, idempotency_key="shared-key"))
        self.assertEqual(clash.exception.status_code, 409)

    def _credential(self, group, worker, original="N1", expires_at=1060.0):
        return issue_grant(
            GrantIssue(
                consumer_group=group,
                worker=worker,
                original_worker=original,
                expires_at=expires_at,
            )
        )["credential"]
