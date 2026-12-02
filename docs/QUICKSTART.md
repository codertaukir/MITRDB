# MITRDB Quickstart — copy-paste karke apne code me daalo
Sab examples verified APIs par hain.
## 0. Dependency + open
```toml
[dependencies]
mitrdb-server = { git = "https://github.com/CODERTAUKIR/MITRDB" }
mitrdb-orm = { git = "https://github.com/CODERTAUKIR/MITRDB" }
```
```rust
use mitrdb_server::{Server, val};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (db, _r) = Server::open("data.db", "data.wal", 1024)?;
    Ok(())
}
```
## 1. Table CRUD
```rust
let (db, _) = Server::open("data.db", "data.wal", 1024)?;
db.table("users").sync("id int primary key, email text not null unique, age int")?;
db.table("users").insert(&[("id", val(1)), ("email", val("a@b.c")), ("age", val(30))])?;
let rows = db.table("users").find().filter("age", ">", val(17)).order_by_desc("age").limit(10).run()?;
db.table("users").update().set("age", val(31)).filter("id", "=", val(1)).run()?;
db.table("users").delete().filter("id", "=", val(1)).run()?;
```
## 2. ORM CRUD
```rust
use mitrdb_orm::*;
#[derive(Model, Debug)]
struct User {
    #[col(primary_key, auto)] id: i64,
    #[col(unique)] email: String,
    age: Option<i32>,
    #[col(default = "'viewer'")] role: String,
    #[col(check = "in ('active','banned')")] status: String,
}
let (db, _) = Server::open("a.db", "a.wal", 64)?;
db.sync::<User>()?;
let u = User { id: 0, email: "a@x.com".into(), age: Some(20), role: "viewer".into(), status: "active".into() };
let id = db.insert_get_id(&u)?;
let f = db.find_by_id::<User, i64>(id)?;
let a = db.find(User::age.gt(18)).order_by(User::id).limit(10).run()?;
db.update::<User>().set(User::age, 31).filter(User::id.eq(id)).run()?;
db.delete::<User>().filter(User::id.eq(id)).run()?;
```
## 3. UPSERT
```rust
use mitrdb_server::{UpsertSet, val};
let t = db.table("users");
t.upsert(&[("id", val(1)), ("name", val("Asha"))], &["id"], &[("name", UpsertSet::Excluded("name".into()))])?;
t.upsert_do_nothing(&[("id", val(1)), ("name", val("Asha"))], &["id"])?;
// SQL:
db.execute_sql("INSERT INTO users (id, name) VALUES (1, 'Asha') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name")?;
db.execute_sql("INSERT INTO users (id, name) VALUES (1, 'Asha') ON CONFLICT (id) DO NOTHING")?;
```
## 4. CHECK IN
```rust
db.table("users").add_check_in("status", &[val("active"), val("banned")])?;
db.table("users").insert(&[("id", val(1)), ("status", val("active"))])?; // ok
// ORM: #[col(check = "in ('active','banned')")] status: String,
// Aur: #[col(check = ">= 0")], #[col(check = "like 'A%'")]. NULL hamesha pass.
```
## 5. Partial unique — sirf SQL, Table API me WHERE nahi hai
```rust
db.execute_sql("CREATE UNIQUE INDEX users_email_active ON users (email) WHERE revoked_at IS NULL")?;
```
## 6. FK
```rust
db.table("posts").add_foreign_key_on("user_id", "users", "id", true)?; // true=CASCADE, false=RESTRICT
// ORM: #[col(references = "users.id")] user_id: i64,
// ORM: #[col(references = "users.id", on_delete = "cascade")] user_id: i64,
```
## 7. DEFAULT
```rust
db.table("users").set_default("role", val("viewer"))?;
// ORM: #[col(default = "'open'")] status: String, #[col(default = "5")] level: i64, #[col(default = "false")] active: bool,
```
## 8. Transactions + savepoints
```rust
db.execute_sql("BEGIN")?;
db.execute_sql("INSERT INTO users (id, email) VALUES (1, 'a@b.c')")?;
db.execute_sql("SAVEPOINT a")?;
db.execute_sql("INSERT INTO users (id, email) VALUES (2, 'b@b.c')")?;
db.execute_sql("ROLLBACK TO a")?;
db.execute_sql("RELEASE a")?;
db.execute_sql("COMMIT")?;
```
## 9. Sessions — Axum ke liye
```rust
let sid = db.create_session();
let users = db.session_table(sid, "users");
db.execute_in_session(sid, "BEGIN")?;
users.insert(&[("id", val(10)), ("email", val("dev@example.com"))])?;
db.execute_in_session(sid, "COMMIT")?;
db.close_session(sid)?;
let sid = db.create_session();
let orm = db.session_orm(sid);
db.execute_in_session(sid, "BEGIN")?;
let id = orm.insert_get_id(&user)?;
db.execute_in_session(sid, "COMMIT")?;
db.close_session(sid)?;
```
## 10. Pagination
```rust
db.table("users").find().order_by("id").limit(10).offset(20).run()?;
db.find(User::id.gt(last_id)).order_by(User::id).limit(10).run()?; // cursor, bade table par yahi
```
## 11. Parameters
```rust
db.execute_sql_params("INSERT INTO users VALUES ($1, $2)", &[val(1), val("O'Brien")])?;
db.execute_sql_params("UPDATE users SET age = age + $1 WHERE id = $2", &[val(1), val(7)])?;
```
## 12. BLOB — 256 KiB se upar
```rust
let w = db.begin_blob_write_default()?; // max 128 MiB
db.write_blob_chunk(&w, &chunk)?; // chunk <= 64 KiB
let blob_ref = db.finish_blob_write(w)?;
```
## Kaunsi API kab?
| Kaam | Use karo |
|---|---|
| Jaldi CRUD | `db.table("...")` |
| Type-safe model | `mitrdb-orm` `Model` |
| UPSERT/CHECK/FK/DEFAULT wali table | Table/ORM, raw SQL refused hoga |
| Partial unique | Sirf `execute_sql("CREATE UNIQUE INDEX ... WHERE ...")` |
| Axum concurrent txn | `create_session` + `session_table` / `session_orm` |
## 5 galtiyan
1. FK/CHECK/DEFAULT wali table par raw SQL INSERT — refused hoga.
2. UNIQUE me kai NULL allowed, sirf asli duplicate reject.
3. Bina filter ke update/delete — ORM error dega, sab rows ke liye `.all()`.
4. Ek-ek row autocommit slow hai — batch VALUES ya ek BEGIN..COMMIT.
5. Bade table par COUNT(*) full scan hai — counter table rakho.
Detail: [README](../README.md) · [ORM](ORM.md) · [Limits](LIMITATIONS.md) · [Roadmap](../ROADMAP.md)

## 13. InsertMany Async - batch-500
Use `insert_many_async` for normal messages, `insert_many` (Sync) for payment/important. Exec per-row path, no `kvs` sort, no batch all-shard lock, `relieve_wal_pressure` per-64 restored (da7fdf8).
Axum: wrap DB call in `spawn_blocking`, never call sync DB core on Tokio loop.
Durability: Async max 10ms power-crash loss, Sync 0 loss.
