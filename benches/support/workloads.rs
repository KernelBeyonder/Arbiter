fn resource_command(case: &str, i: usize) -> String {
    let key = i / 2;
    let resources = match case {
        "independent" => format!("res{i}"),
        "pairs" => format!("res{key}"),
        "hot" if i < 100 => "hot".into(),
        "hot" => format!("res{i}"),
        "readers" => "r:shared".into(),
        "mixed" if i % 100 == 0 => "w:shared".into(),
        "mixed" => "r:shared".into(),
        "overlap" => format!("w:a{key},r:b{},w:b{},w:c{}", i / 4, i / 4, i / 8),
        "dense" => "shared".into(),
        "dense4" => "a,b,c,d".into(),
        _ => unreachable!(),
    };
    format!("true --resources={resources}")
}

pub fn command(case: &str, i: usize, n: usize) -> String {
    let build = match case {
        "no-src" => false,
        "no-dst" => true,
        "few-src" => i < 3,
        "few-dst" => i < n - 3,
        "late-src" => i == n - 2,
        "reversed" => i >= n / 2,
        _ => i < n / 2,
    };
    let task = if build { "cargo build" } else { "cargo test" };
    match case {
        "no-src" | "no-dst" | "few-src" | "few-dst" | "late-src" | "reversed"
        | "cargo-disjoint" => format!("{task} --resources=res{i}"),
        "cargo-readers" | "duplicates" => format!("{task} --resources=r:shared"),
        "cargo-partial" => format!("{task} --resources=res{}", i % (n / 2)),
        "cargo-shared" => task.to_owned(),
        "profiles" => {
            let cmds = [
                "apt update",
                "apt install tool",
                "git fetch",
                "git merge",
                "terraform init",
                "terraform plan",
                "terraform apply",
                "npm ci",
                "npm run build",
                "cargo build",
                "cargo test",
                "cargo clean",
            ];
            cmds[i % cmds.len()].into()
        }
        _ => resource_command(case, i),
    }
}
