import assert from "node:assert/strict";
import { test } from "node:test";
import { reviewItems, reviewOutcome, deadlineNotice } from "../assignments/static/js/workbench/delivery-review.js";
import { changeMonth, deadlineDay } from "../assignments/static/js/workbench/home-widgets.js";
import { isStandardLayout, planLayout, readLayout, layoutColumns } from "../assignments/static/js/workbench/home-layout.js";
import { deskItems } from "../assignments/static/js/workbench/overview.js";

test("new modules stay opt-in and retain customized positions and widths", () => {
  const ids = ["banner","agenda","today","courses","messages","deadlines","scores","month","exams","recent","saved"];
  const layout = readLayout(ids, readLayout(ids.slice(0, 5)));
  assert.ok(isStandardLayout(layout));
  assert.deepEqual(layout.filter(t => !t.off).map(t => t.id), ids.slice(0,5));
  const custom = readLayout(ids, [{ id:"scores", span:4 }, { id:"banner", span:2, off:true }]);
  assert.equal(custom[0].span, 4);
  assert.equal(custom[1].off, true);
  assert.ok(!isStandardLayout(custom));
  assert.deepEqual(readLayout(ids, custom), custom);
});

test("mini calendar handles leap days and saved layouts skip retired widgets", () => {
  assert.equal(changeMonth("2024-01-31", 1), "2024-02-29");
  assert.equal(changeMonth("2026-03-31", -1), "2026-02-28");
  assert.equal(changeMonth("2026-12-02", 1), "2027-01-02");
  const tiles = readLayout(["agenda","month","deadlines"], [{id:"links"}, {id:"progress"}, {id:"agenda",span:4}]);
  assert.deepEqual(tiles.map(t => [t.id,t.off]), [["agenda",false],["month",true],["deadlines",true]]);
});

test("live checks require explicit submission, with draft, group, session and unknown cases", () => {
  assert.deepEqual(reviewOutcome({ state:"submitted", team:true, requires_confirmation:true }), ["attention","小組待你確認"]);
  assert.deepEqual(reviewOutcome({ state:"submitted", team:true }), ["sent","小組已送出"]);
  assert.deepEqual(reviewOutcome({ state:"draft", file_count:1 }), ["attention","草稿未送出"]);
  for (const state of ["new","reopened"]) assert.equal(reviewOutcome({state})[0],"attention");
  for (const status of ["已繳交","Submitted for grading"]) assert.equal(reviewOutcome({status})[0],"sent");
  for (const status of ["尚未繳交","Draft (not submitted)"]) assert.equal(reviewOutcome({status})[0],"attention");
  for (const data of [null, {}, {file_count:1}, {status:"非本人已提交"}, {state:"other",status:"已繳交"}])
    assert.equal(reviewOutcome(data)[0],"unknown");
  assert.equal(deadlineNotice({groups:{mail:[{conditional:true}]}}), "");
  assert.match(deadlineNotice({groups:{announcements:[{evidence:true}]}}),/可能異動/);
  assert.match(deadlineNotice({groups:{mail:[{evidence:true,conditional:true}]}}),/班別/);
});

test("review and calendar honor the agenda's semester, ignored rows, midnight, missing deadlines and drafts", () => {
  const term = "115-1", today = "2026-12-21";
  const row = (id, due, status, changes={}) => ({
    dataset:{uid:String(id),course:"資料結構",courseId:"101",semester:term,primaryStatus:status,hasDue:due?"1":"0",
      dueTs:Date.parse("2026-12-"+due+"+08:00")/1000,...changes},
    querySelector:()=>({getAttribute:()=>"https://e3p.nycu.edu.tw/mod/assign/view.php?id="+id}),
  });
  const rows = [row(1,"21T12:00","completed"),row(2,"21T18:00","graded"),row(3,"28T00:00","pending"),
    row(4,"28T00:01","pending"),row(5,null,"pending",{submission:"草稿"}),row(6,null,"pending"),
    row(7,"21T00:00","pending",{semester:"custom"}),row(8,"21T00:00","pending",{semester:"114-2"}),
    row(9,"21T00:00","pending"),row(10,"19T22:00","overdue")];
  const items = deskItems(rows,[term],new Set(["9"]),[],[],Date.parse(today)/1000);
  assert.deepEqual(reviewItems(items,term,today,false).map(i=>i.uid),["5","3","1"]);
  assert.equal(reviewItems(items,term,today,true).length,6);
  assert.equal(deadlineDay(items.find(i => i.uid === "3")), "2026-12-27");
  assert.equal(deadlineDay(items.find(i => i.uid === "4")), "2026-12-28");
  assert.equal(deadlineDay(items.find(i => i.uid === "5")), "");
  assert.equal(deadlineDay({deadline:{day:"2026-12-28", time:"00:00"}, status:"quiz", dueTs:0}), "2026-12-28");
});

test("saved left and right slots never swap to match other rows", () => {
  const items = readLayout(["banner","agenda","today","courses","messages","exams","scores","month"]);
  items[6].off = items[7].off = false;
  items[7].span = 6;
  const plan = planLayout(items);
  assert.deepEqual(plan.map(c => [c.id, c.col, c.span]), [
    ["banner",1,6], ["agenda",1,4], ["today",5,2], ["courses",1,2], ["messages",3,4],
    ["scores",1,6], ["month",1,6],
  ]);
  assert.equal(items[6].span, 3);
  assert.equal(planLayout(items, false)[5].span, 3);
  assert.deepEqual(layoutColumns(plan, true).map(c=>c.ids), [
    ["banner"], ["agenda"], ["today"], ["courses"], ["messages"], ["scores","month"]
  ]);
  [items[3],items[4]] = [items[4],items[3]];
  assert.deepEqual(layoutColumns(planLayout(items),true).map(c=>c.ids), [
    ["banner"], ["agenda","messages"], ["today","courses"], ["scores","month"]
  ]);
});

test("a short course list cannot pull deadlines into the calendar row by default", () => {
  const saved = [["month",4],["courses",2],["agenda",2],["messages",2],["deadlines",2],["today",3],["scores",2]];
  const plan = planLayout(saved.map(([id,span])=>({id,span})));
  assert.deepEqual(plan.map(c => [c.id,c.row,c.col,c.span]), [
    ["month",1,1,4], ["courses",1,5,2],
    ["agenda",2,1,2], ["messages",2,3,2], ["deadlines",2,5,2],
    ["today",3,1,3], ["scores",3,4,3],
  ]);
  assert.deepEqual(layoutColumns(plan).map(c=>c.ids),saved.map(([id])=>[id]));
  assert.deepEqual(layoutColumns(plan,true).find(c=>c.ids[0]==="courses").ids,["courses","deadlines"]);
});

test("all four-card width combinations keep order and never intersect or overflow", () => {
  for (let mask = 0; mask < 256; mask++) {
    const items = Array.from({length:4}, (_, id) => ({ id, span:[2,3,4,6][(mask >> (id*2)) & 3] }));
    for (const fill of [true,false]) {
      const plan = planLayout(items, fill);
      for (const compact of [true, false]) {
        const lanes = layoutColumns(plan,compact);
        const restored = lanes.flatMap(({col,span,row,ids}) =>
          ids.map((id,i)=>({id,col,span,row:row+i})));
        if (!compact) assert.equal(lanes.length,items.length);
        assert.deepEqual(restored.sort((a,b)=>a.id-b.id),plan);
      }
      const rows = new Map();
      for (const [i, cell] of plan.entries()) {
        assert.equal(cell.id, i);
        if (!fill) assert.equal(cell.span, items[i].span);
        assert.ok(cell.col >= 1 && cell.col + cell.span <= 7);
        const bits = ((1 << cell.span) - 1) << (cell.col - 1);
        const occupied = rows.get(cell.row) || 0;
        assert.equal(bits & occupied, 0);
        rows.set(cell.row, bits | occupied);
        if (i && cell.row === plan[i-1].row) assert.ok(plan[i-1].col < cell.col);
      }
      if (fill) assert.ok([...rows.values()].every(bits => bits === 63));
    }
  }
});
