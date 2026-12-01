mod output;
mod parse;

use coldspool::{Asset, Config, Error, Fault, Id, Result, Spool, Tier, ingest::Input};
use parse::Arguments;
use std::{
    env,
    path::{Path, PathBuf},
};

const USAGE: &str = "Sequential archive media and deferred object retrieval
Usage: coldspool [--root DIRECTORY] [--stop POINT] COMMAND

  init [--capacity BYTES] [--drive ID] [--batch-bytes BYTES]
  config
  volume create ID [--capacity BYTES]
  volume use ID
  volume list
  volume inspect ID
  volume seal ID
  volume roll CURRENT NEXT [--capacity BYTES]
  archive VOLUME BATCH [--tier rush|standard|bulk] [--at EPOCH] KEY=FILE ...
  archive-receipt VOLUME BATCH
  batch span BATCH [--tier rush|standard|bulk] [--at EPOCH] --volumes V1,V2,... KEY=FILE ...
  batch receipt BATCH
  batch verify BATCH
  catalog list
  catalog get KEY
  catalog history KEY
  catalog retention EPOCH
  retrieve enqueue REQUEST KEY DESTINATION [--tier rush|standard|bulk]
  retrieve plan [--limit COUNT]
  retrieve run [--limit COUNT] [--trace]
  retrieve list
  retrieve status REQUEST
  retrieve deliver REQUEST
  retrieve receipt REQUEST
  retrieve audit REQUEST
  retrieve retry REQUEST
  retrieve cancel REQUEST
  retrieve reclaim REQUEST
  repair inventory
  repair audit
  repair verify VOLUME [--trace]
  repair trim VOLUME
  repair rearchive OPERATION KEY GENERATION DESTINATION_VOLUME
  repair receipt OPERATION
  repair retire-plan VOLUME
  repair retire VOLUME
  fault-points

--root defaults to ./spool. Deliveries appear in ROOT/delivered/DESTINATION.bin.
--stop requests a single controlled exit at a supported durable boundary.
";

pub(crate) fn run() -> Result<i32> {
    let mut args = Arguments::from_env(env::args_os())?;
    let root = args
        .option_path("--root")?
        .unwrap_or_else(|| PathBuf::from("spool"));
    let fault = args.option("--stop")?.map_or(Fault::default(), Fault::at);
    let Some(command) = args.next() else {
        print!("{USAGE}");
        return Ok(0);
    };
    match command.as_str() {
        "--help" | "-h" | "help" => {
            args.finish()?;
            print!("{USAGE}");
            return Ok(0);
        }
        "--version" | "version" => {
            args.finish()?;
            println!("coldspool {}", env!("CARGO_PKG_VERSION"));
            return Ok(0);
        }
        "fault-points" => {
            args.finish()?;
            for point in coldspool::Stop::ALL {
                println!("{point}");
            }
            return Ok(0);
        }
        "init" => return init(&root, args),
        "config" | "volume" | "archive" | "archive-receipt" | "batch" | "catalog" | "retrieve"
        | "repair" => {}
        _ => {
            return Err(Error::Invalid(format!(
                "unknown command {command:?}; see coldspool --help"
            )));
        }
    }
    let spool = Spool::open(&root)?;
    match command.as_str() {
        "config" => {
            args.finish()?;
            let config = spool.config();
            let writer = spool
                .writer()?
                .map_or_else(|| "-".to_owned(), |id| id.to_string());
            println!(
                "v1\tdrive={}\tcapacity={}\tbatch_bytes={}\twriter={writer}",
                config.drive, config.default_capacity, config.max_batch_bytes
            );
        }
        "volume" => volume(&spool, args, fault)?,
        "archive" => archive(&spool, args, fault)?,
        "batch" => batch(&spool, args, fault)?,
        "archive-receipt" => {
            let (volume, batch) = archive_ids(&mut args)?;
            args.finish()?;
            for record in spool.archive_receipt(&volume, &batch)? {
                output::record(&record);
            }
        }
        "catalog" => catalog(&spool, args)?,
        "retrieve" => return retrieve(&spool, args, fault),
        "repair" => return repair(&spool, args, fault),
        _ => unreachable!("validated top-level command"),
    }
    Ok(0)
}

fn init(root: &Path, mut args: Arguments) -> Result<i32> {
    let mut config = Config::default();
    if let Some(capacity) = args.option("--capacity")? {
        config.default_capacity = capacity;
    }
    if let Some(drive) = args.option("--drive")? {
        config.drive = drive;
    }
    if let Some(bytes) = args.option("--batch-bytes")? {
        config.max_batch_bytes = bytes;
    }
    args.finish()?;
    let spool = Spool::init(root, config)?;
    println!("initialized\tv1\t{}", spool.path().display());
    Ok(0)
}

fn volume(spool: &Spool, mut args: Arguments, fault: Fault) -> Result<()> {
    let command = args.required("volume action")?;
    match command.as_str() {
        "create" => {
            let capacity = args.option("--capacity")?;
            let id = args.parse("volume id")?;
            args.finish()?;
            output::volume(&spool.create_volume(&id, capacity)?)?;
        }
        "use" => {
            let id: Id = args.parse("volume id")?;
            args.finish()?;
            spool.use_volume(&id)?;
            println!("writer\t{id}");
        }
        "list" => {
            args.finish()?;
            let medium = spool.media();
            for id in medium.volume_ids()? {
                output::volume(&medium.info(&id)?)?;
            }
        }
        "inspect" => {
            let id = args.parse("volume id")?;
            args.finish()?;
            output::inspection(&spool.inspect_volume(&id)?)?;
        }
        "seal" => {
            let id = args.parse("volume id")?;
            args.finish()?;
            output::seal(&spool.seal_archive(&id, fault)?);
        }
        "roll" => {
            let capacity = args.option("--capacity")?;
            let current = args.parse("current volume")?;
            let next = args.parse("next volume")?;
            args.finish()?;
            output::seal(&spool.roll_volume(&current, &next, capacity, fault)?);
            println!("writer\t{next}");
        }
        _ => return Err(Error::Invalid(format!("unknown volume action {command:?}"))),
    }
    Ok(())
}

fn archive_ids(args: &mut Arguments) -> Result<(Id, Id)> {
    Ok((args.parse("volume id")?, args.parse("archive batch id")?))
}

fn archive(spool: &Spool, mut args: Arguments, fault: Fault) -> Result<()> {
    let tier: Tier = args.option("--tier")?.unwrap_or_default();
    let epoch = args.option("--at")?;
    let (volume, batch) = archive_ids(&mut args)?;
    let inputs = read_inputs(spool, args, tier)?;
    let receipt = if let Some(epoch) = epoch {
        spool.archive_batch_at(&volume, &batch, &inputs, epoch, fault)?
    } else {
        spool.archive_batch(&volume, &batch, &inputs, fault)?
    };
    println!(
        "archive\t{}\t{}\talready_committed={}\trecords={}\tmedia_syncs={}\tmetadata_updates={}\tbytes_written={}",
        receipt.volume,
        receipt.batch,
        receipt.already_committed,
        receipt.records.len(),
        receipt.writes.media_syncs,
        receipt.writes.metadata_updates,
        receipt.writes.bytes_written,
    );
    for record in &receipt.records {
        output::record(record);
    }
    Ok(())
}

fn batch(spool: &Spool, mut args: Arguments, fault: Fault) -> Result<()> {
    let action = args.required("batch action")?;
    match action.as_str() {
        "span" => {
            let tier: Tier = args.option("--tier")?.unwrap_or_default();
            let epoch = args.option("--at")?;
            let volumes = args
                .option::<String>("--volumes")?
                .ok_or_else(|| Error::Invalid("batch span requires --volumes".into()))?;
            let volumes = volumes
                .split(',')
                .filter(|item| !item.is_empty())
                .map(|item| item.parse::<Id>())
                .collect::<Result<Vec<_>>>()?;
            let id: Id = args.parse("archive batch id")?;
            let inputs = read_inputs(spool, args, tier)?;
            let receipt = if let Some(epoch) = epoch {
                spool.spanned_archive_batch_at(&volumes, &id, &inputs, epoch, fault)?
            } else {
                spool.spanned_archive_batch(&volumes, &id, &inputs, fault)?
            };
            println!(
                "batch\t{}\talready_committed={}\tobjects={}\tvolumes={}\tmedia_syncs={}\tmetadata_updates={}\tbytes_written={}",
                receipt.batch,
                receipt.already_committed,
                receipt.objects.len(),
                receipt.used_volumes().len(),
                receipt.writes.media_syncs,
                receipt.writes.metadata_updates,
                receipt.writes.bytes_written,
            );
            for object in &receipt.objects {
                output::batch_object(&receipt.batch, object);
            }
        }
        "receipt" | "verify" => {
            let id = args.parse("archive batch id")?;
            args.finish()?;
            let receipt = spool
                .spanned_receipt(&id)?
                .ok_or_else(|| Error::Missing(format!("spanned batch receipt {id}")))?;
            for object in &receipt.objects {
                output::batch_object(&receipt.batch, object);
            }
            if action == "verify" {
                let objects = spool.verify_spanned_receipt(&id)?;
                println!(
                    "verified\t{}\tobjects={}\tvolumes={}",
                    id,
                    objects,
                    receipt.used_volumes().len(),
                );
            }
        }
        _ => return Err(Error::Invalid(format!("unknown batch action {action:?}"))),
    }
    Ok(())
}

fn read_inputs(spool: &Spool, args: Arguments, tier: Tier) -> Result<Vec<Input>> {
    let mut inputs = Vec::new();
    let mut remaining = spool.config().max_batch_bytes;
    for member in args.into_items() {
        let (key, path) = member
            .split_once('=')
            .ok_or_else(|| Error::Invalid(format!("expected KEY=FILE, got {member:?}")))?;
        if path.is_empty() {
            return Err(Error::Invalid(format!("missing path for {key}")));
        }
        let file = std::fs::File::open(path).map_err(|error| Error::Io {
            operation: "open archive input",
            path: PathBuf::from(path),
            source: error,
        })?;
        let length = file
            .metadata()
            .map_err(|error| Error::Io {
                operation: "inspect archive input",
                path: PathBuf::from(path),
                source: error,
            })?
            .len();
        if length > remaining || inputs.len() >= 4096 {
            return Err(Error::Invalid(
                "archive batch exceeds configured input limit".into(),
            ));
        }
        let input = Input::from_file(key.parse()?, tier, Path::new(path))?;
        remaining = remaining
            .checked_sub(input.bytes.len() as u64)
            .ok_or_else(|| Error::Invalid("archive batch exceeds configured input limit".into()))?;
        inputs.push(input);
    }
    Ok(inputs)
}

fn catalog(spool: &Spool, mut args: Arguments) -> Result<()> {
    let action = args.required("catalog action")?;
    let catalog = spool.catalog()?;
    match action.as_str() {
        "list" => {
            args.finish()?;
            for entry in catalog.entries() {
                output::entry(entry);
            }
        }
        "get" => {
            let key = args.parse("object key")?;
            args.finish()?;
            output::entry(catalog.latest(&key)?);
        }
        "history" => {
            let key = args.parse("object key")?;
            args.finish()?;
            catalog.latest(&key)?;
            for entry in catalog.entries().filter(|entry| entry.asset.key == key) {
                output::entry(entry);
                for placement in entry.placements() {
                    println!(
                        "placement\t{}\t{}\t{}",
                        entry.asset, placement.location, placement.operation
                    );
                }
            }
        }
        "retention" => {
            let epoch = args.parse("Unix epoch seconds")?;
            args.finish()?;
            for entry in catalog.entries() {
                let policy = entry.retention();
                println!(
                    "retention\t{}\t{}\t{}\tarchived_at={}\tretain_until={}",
                    entry.asset,
                    entry.tier,
                    policy.state_at(epoch),
                    policy.archived_at,
                    policy.until,
                );
            }
        }
        _ => return Err(Error::Invalid(format!("unknown catalog action {action:?}"))),
    }
    Ok(())
}

fn retrieve(spool: &Spool, mut args: Arguments, fault: Fault) -> Result<i32> {
    let action = args.required("retrieve action")?;
    match action.as_str() {
        "enqueue" => {
            let tier = args.option("--tier")?;
            let request = args.parse("request id")?;
            let key = args.parse("object key")?;
            let destination = args.parse("destination")?;
            args.finish()?;
            output::request(&spool.enqueue(&request, &key, &destination, tier)?);
        }
        "plan" => {
            let limit = args.option("--limit")?.unwrap_or(usize::MAX);
            args.finish()?;
            for item in spool.pending_order(limit)? {
                output::request(&item);
            }
        }
        "run" => {
            let limit = args.option("--limit")?.unwrap_or(usize::MAX);
            let trace = args.flag("--trace")?;
            args.finish()?;
            let batch = spool.stage_pending(limit, fault)?;
            for work in &batch.results {
                println!(
                    "work\t{}\t{}{}",
                    work.request,
                    work.state,
                    output::failure(&work.state)
                );
            }
            output::trace(&batch.trace, trace);
            if batch.failed() != 0 {
                return Ok(1);
            }
        }
        "list" => {
            args.finish()?;
            for item in spool.requests()? {
                output::request(&item);
            }
        }
        "status" | "deliver" | "receipt" | "audit" | "retry" | "cancel" | "reclaim" => {
            let id = args.parse("request id")?;
            args.finish()?;
            match action.as_str() {
                "status" => output::request(&spool.request(&id)?),
                "deliver" => output::delivered(spool, &spool.deliver(&id, fault)?),
                "receipt" => output::delivered(spool, &spool.delivery_receipt(&id)?),
                "audit" => output::delivered(spool, &spool.audit_delivery(&id)?),
                "retry" => output::request(&spool.retry(&id)?),
                "cancel" => output::request(&spool.cancel(&id)?),
                "reclaim" => println!("reclaimed\t{id}\tbytes={}", spool.reclaim(&id)?),
                _ => unreachable!("validated request action"),
            }
        }
        _ => {
            return Err(Error::Invalid(format!(
                "unknown retrieve action {action:?}"
            )));
        }
    }
    Ok(0)
}

fn repair(spool: &Spool, mut args: Arguments, fault: Fault) -> Result<i32> {
    let action = args.required("repair action")?;
    match action.as_str() {
        "audit" => {
            args.finish()?;
            let report = spool.audit_archive()?;
            println!(
                "audit\tvolumes={}\tplacements={}\trequests={}\tunfinished_repairs={}\tinconsistent={}",
                report.volumes,
                report.placements,
                report.requests,
                report.unfinished_repairs,
                report.inconsistent(),
            );
            for finding in &report.findings {
                println!(
                    "finding\t{}\t{}\t{}\t{}",
                    finding.severity, finding.kind, finding.subject, finding.detail
                );
            }
            if report.inconsistent() != 0 {
                return Ok(1);
            }
        }
        "inventory" => {
            args.finish()?;
            let inventory = spool.inventory()?;
            for inspection in &inventory.inspections {
                output::inspection(inspection)?;
            }
            for id in inventory.pending_requests {
                println!("outstanding\t{id}");
            }
            for operation in inventory.pending_repairs {
                println!("unfinished-repair\t{operation}");
            }
            for issue in &inventory.issues {
                println!("issue\t{issue}");
            }
            if !inventory.issues.is_empty() {
                return Ok(1);
            }
        }
        "verify" => {
            let trace = args.flag("--trace")?;
            let id = args.parse("volume id")?;
            args.finish()?;
            let verified = spool.verify_volume(&id)?;
            println!(
                "verify\t{id}\tchecked={}\tissues={}",
                verified.checked,
                verified.issues.len()
            );
            for issue in &verified.issues {
                println!("issue\t{issue}");
            }
            output::trace(&verified.trace, trace);
            if !verified.issues.is_empty() {
                return Ok(1);
            }
        }
        "trim" => {
            let id = args.parse("volume id")?;
            args.finish()?;
            println!("trimmed\t{id}\tbytes={}", spool.trim_volume(&id)?);
        }
        "rearchive" => {
            let operation = args.parse("repair operation")?;
            let asset = Asset::new(args.parse("object key")?, args.parse("generation")?)?;
            let volume = args.parse("destination volume")?;
            args.finish()?;
            output::repair_receipt(&spool.rearchive(&operation, &asset, &volume, fault)?);
        }
        "receipt" => {
            let operation = args.parse("repair operation")?;
            args.finish()?;
            output::repair_receipt(&spool.repair_receipt(&operation)?);
        }
        "retire-plan" | "retire" => {
            let id = args.parse("volume id")?;
            args.finish()?;
            let plan = if action == "retire" {
                spool.retire_volume(&id)?
            } else {
                spool.retire_plan(&id)?
            };
            output::retire(&plan);
            if action == "retire" && !plan.can_retire() {
                return Ok(1);
            }
        }
        _ => return Err(Error::Invalid(format!("unknown repair action {action:?}"))),
    }
    Ok(0)
}
