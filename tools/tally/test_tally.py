import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))

import tally  # noqa: E402
import upstream  # noqa: E402

JAVA = """
package org.infinispan;
/** A class { with braces } in its comment */
@Test(groups="functional")
public class ATest {
    @BeforeMethod public void setup() {}
    @DataProvider public Object[][] data() {return new Object[][]{{"}"}};}
    public void testOne() throws Exception { if(true) { log("public void no() {"); } }
    @Test(enabled=false) public void testOff() {}
    public static void testStatic() {}
    public static void main(String[] args) {}
    public int helper() {return 1;}
    void helper2() {}
    @Test(dataProvider="data") protected void testTwo(Class<? extends List<String>> c) {}
    public void dummy() {}
    static class Inner { public void testInner() {} }
}
class Other { public void testOther() {} }
"""

CLASSES = {"core/dist/ATest": ["testOne", "testTwo"], "core/repl/ATest": ["testThree"], "commons/Tool": []}

INVENTORY = """
| Class | Scope | State | Reason |
|---|---|---|---|
| `core/dist/ATest` | in | partial 1/2 | why |
| `core/repl/ATest` | in | not yet | why |
| `commons/Tool` | out | - | a tool |
"""

MAP = "lib::a::one\tported\tdist/ATest#testOne\t-\nb::two\town\t-\t-\n"

LOG = """
     Running unittests src/lib.rs (target/lib)
running 1 test
test a::one ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
     Running tests/b.rs (target/b)
test two - should panic ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
   Doc-tests infinispan
test src/lib.rs - (line 1) ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
"""


def run(inventory=INVENTORY, mapping=MAP, log=LOG):
    t = tally.Tally(CLASSES, inventory, mapping)
    t.check_states()
    results, errors = tally.parse(log)
    t.errors += errors
    t.check_run(results)
    return t, results


class UpstreamTest(unittest.TestCase):
    def test_methods(self):
        self.assertEqual(upstream.test_methods(JAVA, "ATest"), ["testOne", "testStatic", "testTwo"])


class TallyTest(unittest.TestCase):
    def assertFails(self, text, **kwargs):
        errors = run(**kwargs)[0].errors
        self.assertTrue(any(text in e for e in errors), errors)

    def test_clean_input_and_counts(self):
        t, results = run()
        self.assertEqual(t.errors, [])
        self.assertEqual(results, {"lib::a::one": "ok", "b::two": "ok"})
        total = [line for line in t.table(results).splitlines() if line.startswith("TOTAL")][0].split()
        self.assertEqual(total[1:], ["3", "1", "0", "2", "1", "0", "0"])

    def test_an_unmapped_test_fails(self):
        self.assertFails("b::two has no line", mapping=MAP.split("\n")[0])

    def test_a_line_whose_test_did_not_run_fails(self):
        self.assertFails("lib::gone did not run", mapping=MAP + "lib::gone\town\t-\t-\n")

    def test_an_adapted_line_without_a_note_fails(self):
        self.assertFails("says what differs", mapping=MAP.replace("ported", "adapted"))

    def test_a_class_missing_from_the_inventory_fails(self):
        self.assertFails("no row for commons/Tool", inventory=INVENTORY.replace("| `commons", "| commons"))

    def test_a_class_name_shared_by_two_classes_is_told_apart_by_its_path(self):
        self.assertEqual(run(mapping=MAP.replace("dist/ATest", "ATest"))[0].errors, [])
        self.assertFails("ATest#testNone is not one method", mapping=MAP.replace("#testOne", "#testNone"))

    def test_a_stale_state_fails_and_is_rewritten(self):
        stale = INVENTORY.replace("partial 1/2", "ported")
        self.assertFails("is `partial 1/2`, not `ported`", inventory=stale)
        t = tally.Tally(CLASSES, stale, MAP)
        self.assertEqual(t.with_states(stale), INVENTORY)

    def test_a_method_out_of_scope_is_not_counted_and_not_ported(self):
        inventory = INVENTORY.replace("partial 1/2", "ported") + "\n| `dist/ATest#testTwo` | why |\n"
        self.assertEqual(run(inventory=inventory)[0].errors, [])
        inventory += "| `dist/ATest#testOne` | why |\n"
        self.assertFails("is out of scope", inventory=inventory)

    def test_a_truncated_log_fails(self):
        self.assertFails("cargo counts", log=LOG.replace("test a::one ... ok\n", ""))


if __name__ == "__main__":
    unittest.main()
