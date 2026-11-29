import assert from "node:assert/strict";
import { createHash, createHmac } from "node:crypto";

export async function workFlow({ api, waitFor, instance, secret, counts, restart, ownerHeaders }) {
  const workspace = "/workspaces/studio";
  await api(workspace, {method:"PUT", body:{name:"Studio E2E"}});
  await api("/workspaces/other", {method:"PUT", body:{name:"Other workspace"}});
  const config = {name:"Model work item",agent_id:"fixture-studio",workflow_id:"fixture-model",
    instance_id:instance,input:{},enabled:true};
  await api("/bots/fixture-model", {method:"PUT",body:{revision:0,config}});

  async function pair(role, kind = "device") {
    const {code, grant} = await api(workspace + "/grants", {method:"POST", status:201,
      body:{role,kind,label:role}});
    const paired = await api("/work/pair", {method:"POST",headers:{},body:{code}});
    await api("/work/pair", {method:"POST",headers:{},body:{code},status:401});
    assert.equal(paired.grant.id, grant.id);
    return {id:grant.id, headers:{Authorization:`Bearer ${paired.token}`}};
  }
  const reviewer = await pair("reviewer");
  const operator = await pair("operator");
  const plugin = await pair("viewer","plugin");
  assert.equal((await api("/work/me", {headers:reviewer.headers})).actor_id, reviewer.id);
  assert.equal((await api("/workspaces", {headers:reviewer.headers})).items.length, 1);
  await api("/workspaces/other/work-items", {headers:reviewer.headers,status:403});
  await api("/agents", {headers:reviewer.headers,status:401});
  await api(workspace + "/grants", {headers:operator.headers,status:403});

  const {id:trigger} = await api(workspace + "/triggers", {method:"POST",status:201,
    body:{source:"plane",event_type:"workitem.created",bot_id:"fixture-model",secret_env:"CUEMESH_WEBHOOK_E2E"}});
  const ingress = "/work/ingress/" + trigger;
  const event = {event_id:"evt_1",event_type:"workitem.created",external_id:"SCENE-42",title:"Build a cube"};
  function signed(body, at = String(Math.floor(Date.now()/1000))) {
    return {"x-cuemesh-timestamp":at,
      "x-cuemesh-signature":"sha256="+createHmac("sha256",secret).update(at+"."+JSON.stringify(body)).digest("hex")};
  }
  const send = (body, status = 202, auth = signed(body), path = ingress) =>
    api(path, {method:"POST",headers:auth,body,status});
  await send(event,401,{});
  await send(event,401,signed(event,"1"));
  await send({...event,title:"tampered"},401,signed(event));
  assert.equal((await send({...event,event_type:"workitem.updated"},200)).matched,false);
  const [first, second] = await Promise.all([send(event),send(event)]);
  assert.deepEqual(first,second);
  assert(first.run_id);
  await send({...event,title:"changed under same delivery ID"},409);
  const item = workspace + "/work-items/" + first.item_id;
  const list = await api(workspace + "/work-items", {headers:operator.headers});
  assert.equal(list.items.length,1);
  assert.equal(list.items[0].external_id,"SCENE-42");
  const { items: deliveries } = await api(workspace + "/triggers/" + trigger + "/deliveries");
  assert.deepEqual(deliveries,[first]);
  const run = await waitFor(() => api(item + "/runs",{headers:reviewer.headers}),
    ({items})=>["completed","failed","cancelled"].includes(items[0]?.status));
  assert.equal(run.items.length,1);
  assert.equal(run.items[0].status,"completed",JSON.stringify(run));
  assert.equal(run.items[0].id,first.run_id);
  assert.equal((await counts()).writes,2);

  const session = (await api(item,{headers:reviewer.headers})).session_id;
  assert(session);
  await api(`/sessions/${session}/messages`,{method:"POST",body:{role:"user",content:"Original work conversation"}});
  const linked = await api(item + "/session",{headers:reviewer.headers});
  assert.equal(linked.session_id,session);
  assert.equal(linked.messages.at(-1).content,"Original work conversation");

  const archive = item + "/artifacts";
  const model = Buffer.from("test output version 1");
  const v1 = await api(archive,{method:"POST",headers:operator.headers,status:201,body:{name:"scene.blend",data:model.toString("base64")}});
  assert.equal(v1.sha256,createHash("sha256").update(model).digest("hex"));
  const versions = archive + "/" + v1.artifact_id + "/versions";
  const decide = (version, body, client, status = 200) => api(versions + "/" + version + "/review",
    {method:"PUT",body,headers:client.headers,status});
  const approve = {decision:"approved",note:"Version inspected"};
  await decide(1,approve,operator,403);
  await decide(1,approve,plugin,403);
  const approved = await decide(1,approve,reviewer);
  assert.equal(approved.review.actor_id,reviewer.id);
  assert.deepEqual(await decide(1,approve,reviewer),approved);
  await decide(1,{decision:"changes_requested"},reviewer,409);
  const next = {expected_version:1,data:Buffer.from("test output version 2").toString("base64")};
  const v2 = await api(versions,{method:"POST",headers:operator.headers,status:201,body:next});
  assert.equal(v2.version,2);
  assert.notEqual(v2.sha256,v1.sha256);
  assert.equal(v2.review,null);
  await api(versions,{method:"POST",headers:operator.headers,status:412,body:next});
  assert.equal((await api(versions+"/1",{headers:reviewer.headers})).data,model.toString("base64"));
  const itemState = await api(item);
  const reviewing = await api(item,{method:"PATCH",headers:operator.headers,
    body:{revision:itemState.revision,status:"in_review",assignee:"Modeling Lead"}});
  await api(item,{method:"PATCH",headers:operator.headers,status:409,
    body:{revision:reviewing.revision,status:"done"}});
  assert.equal((await decide(2,approve,reviewer)).review.actor_id,reviewer.id);
  const timeline = await api(item+"/events",{headers:reviewer.headers});
  assert.equal(timeline.events.filter(({kind})=>kind==="run.queued").length,1);
  assert.deepEqual(timeline.events.filter(({kind})=>kind==="run.completed").map(({data})=>data.run_id),[first.run_id]);
  assert.equal(timeline.events.filter(({kind})=>kind==="artifact.reviewed").length,2);
  assert.deepEqual((await api(item + "/events?after=" + timeline.next_after,{headers:reviewer.headers})).events,[]);

  await api(item,{method:"PATCH",headers:operator.headers,status:412,body:{revision:itemState.revision,status:"done"}});
  assert.equal((await api(item,{method:"PATCH",headers:operator.headers,body:{revision:reviewing.revision,status:"done"}})).status,"done");

  const {id:triageTrigger} = await api(workspace + "/triggers", {method:"POST",status:201,
    body:{source:"plane",event_type:"workitem.created",secret_env:"CUEMESH_WEBHOOK_E2E"}});
  const triageEvent = {...event,event_id:"queue-only",external_id:"SCENE-43"};
  const accepted = await send(triageEvent,202,signed(triageEvent),"/work/ingress/" + triageTrigger);
  assert.equal(accepted.run_id,null);
  const triagePath = workspace + "/work-items/" + accepted.item_id;
  const triage = await api(triagePath);
  assert.equal(triage.status,"triage");
  assert.equal((await counts()).writes,2);
  const manual = () => api(triagePath + "/runs",{method:"POST",status:202,
    headers:{...ownerHeaders,"Idempotency-Key":"manual-run"},body:{bot_id:"fixture-model"}});
  await api(triagePath,{method:"PATCH",headers:operator.headers,body:{revision:triage.revision,status:"ready"}});
  const scheduled = await manual();
  assert.deepEqual(await manual(),scheduled);
  const manualRun = await waitFor(() => api("/team-runs/" + scheduled.run_id),
    ({status})=>["completed","failed","cancelled"].includes(status));
  assert.equal(manualRun.status,"completed");
  assert.equal((await counts()).writes,3);

  await restart();
  assert.deepEqual(await send(event),first);
  assert.equal((await api("/work/me",{headers:reviewer.headers})).actor_id,reviewer.id);
  assert.equal((await api(versions+"/2",{headers:reviewer.headers})).artifact.review.actor_id,reviewer.id);
  assert.equal((await counts()).writes,3);

  const calendarStart = new Date(Date.now() + 7000);
  const calendar = {
    timezone:"Asia/Tokyo",
    local_time:new Intl.DateTimeFormat("en-GB",{timeZone:"Asia/Tokyo",hour:"2-digit",minute:"2-digit",
      second:"2-digit",hourCycle:"h23"}).format(calendarStart),
    weekdays:[1,2,3,4,5,6,7],
  };
  const schedule = "/bots/fixture-model/schedules/calendar";
  await api(schedule,{method:"PUT",status:400,body:{revision:0,config:{calendar:{...calendar,weekdays:[]},enabled:true}}});
  const entry = await api(schedule,{method:"PUT",body:{revision:0,config:{calendar,enabled:true}}});
  assert.equal(entry.next_run_at_unix,Math.floor(calendarStart.getTime()/1000));
  assert.deepEqual(entry.config.calendar,calendar);
  const {schedules:[dispatched]} = await waitFor(() => api("/bots/fixture-model/schedules"),
    ({schedules})=>Boolean(schedules[0]?.last_run_id));
  assert.equal(dispatched.next_run_at_unix,entry.next_run_at_unix+86400);
  const calendarRun = await waitFor(() => api("/team-runs/" + dispatched.last_run_id),
    ({status})=>["completed","failed","cancelled"].includes(status));
  assert.equal(calendarRun.status,"completed");
  assert.equal((await counts()).writes,4);

  await api(workspace+"/grants/"+reviewer.id,{method:"DELETE",status:204});
  await api(item,{headers:reviewer.headers,status:401});
  await api(workspace+"/triggers/"+trigger,{method:"DELETE",status:204});
  await send({...event,event_id:"evt_2"},404);
  console.log("PASS signed duplicate intake → one work run → scoped artifact review → original session → revocation");
  return {duplicateDeliveries:1,workflowWrites:1,artifactVersions:2,versionedDecisions:2,
    deniedCrossWorkspace:true,pluginCannotReview:true,revokedDevice:true,sameSession:true,persistedAfterRestart:true,triageAndManualRun:true,calendarDispatch:true};
}
