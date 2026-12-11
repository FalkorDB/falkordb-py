import unittest

from falkordb.execution_plan import ExecutionPlan


class TestExecutionPlanDelimiters(unittest.TestCase):
    def test_explain_preserves_all_relationship_types(self):
        lines = [
            "Results",
            "    Project",
            "        Conditional Traverse | (n)-[r:KNOWS|FOLLOWS|LIKES]->(m)",
            "            All Node Scan | (n)",
        ]
        plan = ExecutionPlan(lines)
        operation = plan.collect_operations("Conditional Traverse")[0]

        self.assertEqual(operation.args, "(n)-[r:KNOWS|FOLLOWS|LIKES]->(m)")
        self.assertEqual(str(plan), "\n".join(lines))

    def test_profile_separates_statistics_from_relationship_types(self):
        plan = ExecutionPlan(
            [
                "Results | Records produced: 1, Execution time: 0.15 ms",
                "    Conditional Traverse | (n)-[r:KNOWS|FOLLOWS]->(m)"
                " | Records produced: 1, Execution time: 0.20 ms",
            ]
        )
        operation = plan.collect_operations("Conditional Traverse")[0]

        self.assertEqual(operation.args, "(n)-[r:KNOWS|FOLLOWS]->(m)")
        self.assertEqual(operation.records_produced, 1)
        self.assertEqual(operation.execution_time, 0.20)

    def test_plan_equality_distinguishes_later_relationship_types(self):
        first = ExecutionPlan(
            ["Results", "    Conditional Traverse | (n)-[r:KNOWS|FOLLOWS]->(m)"]
        )
        second = ExecutionPlan(
            ["Results", "    Conditional Traverse | (n)-[r:KNOWS|LIKES]->(m)"]
        )

        self.assertNotEqual(first, second)

    def test_preserves_relationship_types_in_byte_replies(self):
        plan = ExecutionPlan(
            [b"Results", b"    Conditional Traverse | (n)-[r:KNOWS|FOLLOWS]->(m)"]
        )
        operation = plan.collect_operations("Conditional Traverse")[0]

        self.assertEqual(operation.args, "(n)-[r:KNOWS|FOLLOWS]->(m)")

    def test_plain_arguments_and_no_arguments_are_unchanged(self):
        plan = ExecutionPlan(["Results", "    All Node Scan | (n)"])

        self.assertIsNone(plan.structured_plan.args)
        self.assertEqual(plan.collect_operations("All Node Scan")[0].args, "(n)")
