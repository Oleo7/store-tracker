"""Regression coverage for the contact-specific projection and append layout."""
from unittest import TestCase
from unittest.mock import patch

import app as a
from sales_coaching import build_pre_contact_snapshot, coaching_portfolio_customer_ids
from test_planning import default_spreadsheet, FakeWorksheet, NOW


class ContactCoachingProjectionTests(TestCase):
    def setUp(self):
        self.book = default_spreadsheet()
        self.book._store_tracker_enable_read_cache = True
        a._sheet_read_cache.clear()
        a.invalidate_priority_snapshot()
        self.addCleanup(a._sheet_read_cache.clear)
        self.addCleanup(a.invalidate_priority_snapshot)
        clock = patch.object(a, "stockholm_now", return_value=NOW)
        clock.start()
        self.addCleanup(clock.stop)
        self.owner = {"name": "Olle", "user_name": "olle"}

    def compare_projection(self, owner):
        full = a.get_authoritative_priority_snapshot(self.book, today=NOW.date(), as_of=NOW)
        with patch.object(a, "freeze", wraps=a.freeze) as freeze_payload, patch.object(
            a, "next_time_transition", wraps=a.next_time_transition
        ) as transition, patch.object(
            a, "build_current_priority_snapshot", wraps=a.build_current_priority_snapshot
        ) as score:
            scoped = a.get_authoritative_priority_snapshot(
                self.book, today=NOW.date(), as_of=NOW, coaching_owner=owner
            )
            freeze_payload.assert_not_called()
            transition.assert_not_called()
            score.assert_called_once()
            ids = score.call_args.kwargs["customer_ids"]
        self.assertEqual(set(scoped), {"priorities", "snapshot_created_at"})
        self.assertEqual(full["snapshot_created_at"], scoped["snapshot_created_at"])
        for customer in a.get_customer_rows(self.book):
            kwargs = dict(customer=customer, owner=owner, score_version=a.SCORE_VERSION,
                          contact_at=NOW.isoformat(), snapshot_created_at=full["snapshot_created_at"])
            self.assertEqual(
                build_pre_contact_snapshot(priorities=full["priorities"], **kwargs),
                build_pre_contact_snapshot(priorities=scoped["priorities"], **kwargs),
            )
        # A later full read must still contain the other sellers.
        after = a.get_authoritative_priority_snapshot(self.book, today=NOW.date(), as_of=NOW)
        self.assertEqual(after["priorities"], full["priorities"])
        return scoped, ids

    def test_scoped_scores_and_percentiles_match_full_portfolio(self):
        scoped, ids = self.compare_projection(self.owner)
        self.assertEqual(ids, {
            "11111111-1111-4111-8111-111111111111",
            "33333333-3333-4333-8333-333333333333",
            "44444444-4444-4444-8444-444444444444",
        })
        self.assertEqual(len(scoped["priorities"]), 2)
        self.assertTrue(all(row["sales_person"] == "Olle" for row in scoped["priorities"]))

    def test_other_seller_and_empty_owner_are_not_mixed(self):
        scoped, ids = self.compare_projection({"name": "Sofia", "user_name": "sofia"})
        self.assertEqual(len(ids), 1)
        self.assertEqual(len(scoped["priorities"]), 1)
        scoped, ids = self.compare_projection({"name": "Nobody", "user_name": "nobody"})
        self.assertEqual(ids, set())
        self.assertEqual(scoped["priorities"], [])

    def test_legacy_missing_id_keeps_full_scoring_and_exact_rules(self):
        customers = self.book.worksheet("customers_enriched")
        customers.update_cell(2, customers.row_values(1).index("customer_id") + 1, "")
        a.invalidate_sheet_cache(self.book, "customers_enriched")
        scoped, ids = self.compare_projection(self.owner)
        self.assertIsNone(ids)

    def test_alias_normalization_and_cancelled_rows_are_preserved(self):
        customers = [
            {"customer_id": "1", "sales_person": "  OLLE  "},
            {"customer_id": "2", "sales_person": "ÅLLE", "cancelled_flag": "Y"},
            {"customer_id": "3", "sales_person": "Sofia"},
        ]
        self.assertEqual(
            coaching_portfolio_customer_ids(customers, {"name": "Ålle", "user_name": "olle"}),
            {"1", "2"},
        )


class ContactAppendLayoutTests(TestCase):
    def test_complete_schema_reads_layout_once_and_appends_explicitly(self):
        sheet = FakeWorksheet("sales_activities", ["contact_id", "customer", "note"],
                              [["previous", "Existing", "unchanged"]])
        with patch.object(sheet, "get_all_values", wraps=sheet.get_all_values) as all_rows, patch.object(
            sheet, "row_values", wraps=sheet.row_values
        ) as headers:
            result = a.append_dict_rows(sheet, ["contact_id", "customer", "note"],
                                        [{"contact_id": "new", "customer": "New", "note": "saved"}])
            self.assertEqual(result, [3])
            all_rows.assert_called_once()
            headers.assert_not_called()
        self.assertEqual(sheet.values, [["contact_id", "customer", "note"],
                                        ["previous", "Existing", "unchanged"],
                                        ["new", "New", "saved"]])

    def test_missing_column_uses_original_schema_repair(self):
        sheet = FakeWorksheet("sales_activities", ["contact_id"], [["old"]])
        result = a.append_dict_rows(sheet, ["contact_id", "comment"], [
            {"contact_id": "new", "comment": "new comment"}
        ])
        self.assertEqual(result, [3])
        self.assertEqual(sheet.values[0], ["contact_id", "comment"])
        self.assertEqual(sheet.values[1], ["old"])
        self.assertEqual(sheet.values[2], ["new", "new comment"])

    def test_orphan_cell_and_padded_header_never_shift_or_overwrite(self):
        sheet = FakeWorksheet("sales_activities", ["contact_id", "comment"],
                              [["old", "old comment"], [], ["", "", "", "orphan"]])
        # gspread full reads can pad the header to the longest data row.
        def padded():
            rows = [list(row) for row in sheet.values]
            width = max(map(len, rows))
            return [row + [""] * (width-len(row)) for row in rows]
        with patch.object(sheet, "get_all_values", side_effect=padded), patch.object(
            sheet, "row_values", wraps=sheet.row_values
        ) as headers:
            result = a.append_dict_rows(sheet, ["contact_id", "comment"],
                                        [{"contact_id": "new", "comment": "saved"}])
            headers.assert_called_once_with(1)
        self.assertEqual(result, [5])
        self.assertEqual(sheet.values[3], ["", "", "", "orphan"])
        self.assertEqual(sheet.values[4], ["new", "saved"])

    def test_duplicate_freezer_columns_keep_single_value_contract(self):
        sheet = FakeWorksheet("sales_activities", ["contact_id", "freezer", "freezer"])
        a.append_dict_row(sheet, ["contact_id", "freezer"],
                          {"contact_id": "new", "freezer": "1"},
                          single_value_columns=["freezer"])
        self.assertEqual(sheet.values[1], ["new", "1", ""])

    def test_planning_layout_fast_path_keeps_existing_rows(self):
        sheet = FakeWorksheet(a.PLANNED_ACTIVITIES_SHEET, ["activity_id", "status"],
                              [["existing", "completed"]])
        with patch.object(sheet, "get_all_values", wraps=sheet.get_all_values) as rows:
            a.append_dict_row(sheet, ["activity_id", "status"],
                              {"activity_id": "followup", "status": "planned"})
            rows.assert_called_once()
        self.assertEqual(sheet.values[1:], [["existing", "completed"], ["followup", "planned"]])
