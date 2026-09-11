import express from "express";
const err = (status, message) => Object.assign(new Error(message), { status });
const clean = (v, max = 2000) =>
  String(v ?? "")
    .trim()
    .slice(0, max);
export function createGroupWorkspaceRouter({ db, requireAuth, growth }) {
  const r = express.Router(),
    church = (req) => req.user.church_id;
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      const status = e.status || 500;
      if (status === 500) console.error("[group-workspace]", e.message);
      res
        .status(status)
        .json({ error: status === 500 ? "Could not complete the group action. Please retry." : e.message });
    }
  };
  const route = (method, path, fn) => r[method](path, requireAuth, growth, wrap(fn));
  async function group(req, { leader = false, discover = false } = {}) {
    const g = await db.oneOrNone("select * from church_groups where id=$1 and church_id=$2 and active=true", [
      req.params.groupId,
      church(req),
    ]);
    if (!g) throw err(404, "Group not found.");
    const manages = ["admin", "super", "pastor"].includes(req.user.role) || g.leader_member_pk === req.user.id;
    const membership = await db.oneOrNone(
      "select id,member_role from church_group_members where group_id=$1 and church_id=$2 and member_pk=$3 and active=true",
      [g.id, church(req), req.user.id]
    );
    if (leader && !manages) throw err(403, "Only this group’s leader or a church administrator can manage it.");
    if (!leader && !manages && !membership && !(discover && g.discoverable))
      throw err(403, "Join this group before opening its member workspace.");
    return { ...g, manages, membership };
  }
  route("get", "/church-life/group-workspace", async (req, res) => {
    const groups = await db.manyOrNone(
      `select g.id,g.name,g.description,g.default_location,g.meeting_day_of_week,g.meeting_start_time,g.discoverable,g.version,g.leader_member_pk,(g.leader_member_pk=$2 or $3)as manages,m.id is not null as joined,j.status as request_status from church_groups g left join church_group_members m on m.group_id=g.id and m.member_pk=$2 and m.active=true left join church_group_join_requests j on j.group_id=g.id and j.member_pk=$2 where g.church_id=$1 and g.active=true and (g.discoverable or m.id is not null or g.leader_member_pk=$2 or $3)order by g.name`,
      [church(req), req.user.id, ["admin", "pastor", "super"].includes(req.user.role)]
    );
    res.json({ groups });
  });
  route("post", "/church-life/group-workspace/:groupId/join", async (req, res) => {
    const g = await group(req, { discover: true });
    if (g.membership) return res.json({ ok: true, joined: true });
    const request = await db.one(
      `insert into church_group_join_requests(church_id,group_id,member_pk,message)values($1,$2,$3,$4)on conflict(group_id,member_pk)do update set status='PENDING',message=excluded.message,updated_at=now()returning *`,
      [church(req), g.id, req.user.id, clean(req.body.message, 1000)]
    );
    res.json({ request });
  });
  route("post", "/church-life/group-workspace/:groupId/leave", async (req, res) => {
    const g = await group(req);
    if (g.leader_member_pk === req.user.id)
      throw err(409, "Ask a church administrator to appoint the next leader before leaving.");
    await db.none(
      "update church_group_members set active=false,updated_at=now(),updated_by=$3 where group_id=$1 and church_id=$2 and member_pk=$3",
      [g.id, church(req), req.user.id]
    );
    await db.none(
      "update church_group_join_requests set status='CANCELLED',updated_at=now()where group_id=$1 and member_pk=$2",
      [g.id, req.user.id]
    );
    res.json({ ok: true });
  });
  route("get", "/church-life/group-workspace/:groupId", async (req, res) => {
    const g = await group(req);
    const offset = Math.max(0, Number(req.query.offset) || 0);
    const posts = await db.manyOrNone(
      "select p.id,p.author_id,m.full_name as author,p.message,p.resource_url,p.created_at from church_group_posts p left join members m on m.id=p.author_id where p.group_id=$1 and p.church_id=$2 and p.deleted_at is null order by p.created_at desc,p.id desc limit 50 offset $3",
      [g.id, church(req), offset]
    );
    const requests = g.manages
      ? await db.manyOrNone(
          "select j.*,m.full_name from church_group_join_requests j join members m on m.id=j.member_pk where j.group_id=$1 and j.church_id=$2 and j.status='PENDING'order by j.created_at",
          [g.id, church(req)]
        )
      : [];
    res.json({
      group: {
        id: g.id,
        name: g.name,
        description: g.description,
        manages: g.manages,
        discoverable: g.discoverable,
        version: g.version,
      },
      posts: posts.map((p) => ({ ...p, canDelete: g.manages || p.author_id === req.user.id })),
      requests,
      meta: { offset, limit: 50 },
    });
  });
  route("patch", "/church-life/group-workspace/:groupId", async (req, res) => {
    const g = await group(req, { leader: true });
    const updated = await db.oneOrNone(
      "update church_groups set discoverable=$3,version=version+1,updated_at=now()where id=$1 and church_id=$2 and version=$4 returning id,version,discoverable",
      [g.id, church(req), req.body.discoverable === true, Number(req.body.version)]
    );
    if (!updated) throw err(409, "The group changed. Reload before saving.");
    res.json({ group: updated });
  });
  route("post", "/church-life/group-workspace/:groupId/requests/:id", async (req, res) => {
    const g = await group(req, { leader: true });
    const approved = req.body.approve === true;
    await db.tx(async (t) => {
      const request = await t.oneOrNone(
        "select * from church_group_join_requests where id=$1 and group_id=$2 and church_id=$3 and status='PENDING'for update",
        [req.params.id, g.id, church(req)]
      );
      if (!request) throw err(409, "This request is already resolved.");
      if (approved) {
        const old = await t.oneOrNone("select id from church_group_members where group_id=$1 and member_pk=$2", [
          g.id,
          request.member_pk,
        ]);
        if (old)
          await t.none("update church_group_members set active=true,updated_by=$2,updated_at=now()where id=$1", [
            old.id,
            req.user.id,
          ]);
        else
          await t.none(
            "insert into church_group_members(church_id,group_id,member_pk,member_role,created_by,updated_by)values($1,$2,$3,'MEMBER',$4,$4)",
            [church(req), g.id, request.member_pk, req.user.id]
          );
      }
      await t.none("update church_group_join_requests set status=$2,reviewed_by=$3,updated_at=now()where id=$1", [
        request.id,
        approved ? "APPROVED" : "DECLINED",
        req.user.id,
      ]);
    });
    res.json({ ok: true });
  });
  route("post", "/church-life/group-workspace/:groupId/posts", async (req, res) => {
    const g = await group(req);
    const message = clean(req.body.message);
    if (!message) throw err(400, "Write a message.");
    let resource = null;
    if (req.body.resourceUrl) {
      try {
        const url = new URL(req.body.resourceUrl);
        if (url.protocol !== "https:") throw new Error();
        resource = url.href;
      } catch {
        throw err(400, "Shared resources must use a complete HTTPS link.");
      }
    }
    const post = await db.one(
      "insert into church_group_posts(church_id,group_id,author_id,message,resource_url)values($1,$2,$3,$4,$5)returning *",
      [church(req), g.id, req.user.id, message, resource]
    );
    res.status(201).json({ post });
  });
  route("delete", "/church-life/group-workspace/:groupId/posts/:id", async (req, res) => {
    const g = await group(req);
    const row = await db.oneOrNone(
      "update church_group_posts set deleted_at=now(),deleted_by=$4 where id=$1 and group_id=$2 and church_id=$3 and deleted_at is null and (author_id=$4 or $5) returning id",
      [req.params.id, g.id, church(req), req.user.id, g.manages]
    );
    if (!row) throw err(403, "You may remove your own messages; leaders may moderate their group.");
    res.json({ ok: true });
  });
  return r;
}
