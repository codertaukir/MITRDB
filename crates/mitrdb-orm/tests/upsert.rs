use mitrdb_orm::*;
#[derive(Debug, PartialEq)]
struct User {
    id: i64,
    email: String,
    age: Option<i32>,
}
#[allow(non_upper_case_globals)]
impl User {
    const id: Col<User, i64> = Col::new("id");
    const email: Col<User, String> = Col::new("email");
    const age: Col<User, Option<i32>> = Col::new("age");
}
impl Model for User {
    const TABLE: &'static str = "users";
    const COLUMNS: &'static [ColumnMeta] = &[
        ColumnMeta::of::<i64>("id").primary_key(),
        ColumnMeta::of::<String>("email").unique(),
        ColumnMeta::of::<Option<i32>>("age"),
    ];
    fn to_row(&self) -> Vec<(&'static str, Value)> {
        vec![
            ("id", self.id.to_value()),
            ("email", self.email.to_value()),
            ("age", self.age.to_value()),
        ]
    }
    fn from_row(r: &RowRef) -> Result<Self> {
        Ok(User {
            id: r.get("id")?,
            email: r.get("email")?,
            age: r.get("age")?,
        })
    }
}
fn u(id: i64, email: &str, age: Option<i32>) -> User {
    User {
        id,
        email: email.to_string(),
        age,
    }
}
#[test]
fn orm_upsert_do_nothing_update_insert() {
    let dir = std::env::temp_dir().join(format!("mitrdb_orm_upsert_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (db, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 64).unwrap();
    db.sync::<User>().unwrap();
    db.insert(&u(1, "a@x.com", Some(25))).unwrap();
    let n = db
        .upsert(
            &u(1, "a2@x.com", Some(26)),
            &["id"],
            &[("email", UpsertSet::Excluded("email".to_string()))],
        )
        .unwrap();
    assert_eq!(n, 1);
    let row = db.find(User::id.eq(1)).run().unwrap();
    assert_eq!(row, vec![u(1, "a2@x.com", Some(25))]);
    let n2 = db
        .upsert_do_nothing(&u(1, "b@x.com", Some(99)), &["id"])
        .unwrap();
    assert_eq!(n2, 0);
    let row2 = db.find(User::id.eq(1)).run().unwrap();
    assert_eq!(row2, vec![u(1, "a2@x.com", Some(25))]);
    let n3 = db
        .upsert(
            &u(2, "c@x.com", Some(30)),
            &["id"],
            &[("email", UpsertSet::Excluded("email".to_string()))],
        )
        .unwrap();
    assert_eq!(n3, 1);
    assert_eq!(db.all::<User>().run().unwrap().len(), 2);
}
