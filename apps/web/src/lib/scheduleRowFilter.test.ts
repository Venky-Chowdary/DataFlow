import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { describeScheduleRowFilter, scheduleRowFilterLabel } from "./scheduleRowFilter.js";

describe("schedule row filter (DW-D442)", () => {
  it("describes a predicate and a composition", () => {
    assert.equal(describeScheduleRowFilter({ column: "id", op: "ne", value: 7 }), "id ≠ 7");
    assert.equal(
      describeScheduleRowFilter({
        and: [
          { column: "id", op: "not_in", value: [3, 4] },
          { or: [{ column: "id", op: "lt", value: 10 }, { column: "city", op: "eq", value: "c20" }] },
        ],
      }),
      "id not in (3, 4) and (id < 10 or city = 'c20')",
    );
    assert.equal(describeScheduleRowFilter({ column: "email", op: "is_not_null" }), "email is not null");
    assert.equal(describeScheduleRowFilter({}), "");
    assert.equal(describeScheduleRowFilter(undefined), "");
  });

  it("labels a filter, no filter, and a filter that was never recorded", () => {
    assert.equal(
      scheduleRowFilterLabel({ source_filter: { column: "id", op: "ne", value: 7 } }),
      "Only rows where id ≠ 7",
    );
    assert.equal(scheduleRowFilterLabel({ source_filter: {}, source_filter_recorded: true }), "None — every row");
    assert.match(scheduleRowFilterLabel({ source_filter: {}, source_filter_recorded: false }), /^Not recorded/);
  });
});
