use coldspool::{
    Result, Spool,
    catalog::Entry,
    ingest::SealReceipt,
    repair::{Inspection, Receipt, RetirePlan, TrimReceipt},
    retrieve::{Request, State},
    staging::Delivered,
    volume::{Record, Trace, VolumeInfo},
};

pub(super) fn volume(info: &VolumeInfo) -> Result<()> {
    println!(
        "volume\t{}\t{}\tcapacity={}\trecords={}\tdata_end={}\tcommitted_end={}\tphysical_end={}\tavailable={}",
        info.id,
        info.state(),
        info.capacity,
        info.watermark.records,
        info.watermark.data_end,
        info.watermark.committed_end(),
        info.physical_end,
        info.available()?,
    );
    Ok(())
}

pub(super) fn inspection(report: &Inspection) -> Result<()> {
    volume(&report.info)?;
    println!(
        "inspect\t{}\tstate={}\tcommitted_records={}\tcommitted_data_end={}\tcommitted_end={}\treadable={}\tunpublished={}\tretired={}\ttail_bytes={}\ttail_frames={}\tunknown_at={}",
        report.info.id,
        report.info.state(),
        report.info.watermark.records,
        report.info.watermark.data_end,
        report.info.watermark.committed_end(),
        report.readable_records,
        report.unpublished_records,
        report.retired,
        report.tail.bytes,
        report.tail.complete_frames,
        report
            .tail
            .first_unclassified_offset
            .map_or_else(|| "-".to_owned(), |offset| offset.to_string()),
    );
    for frame in &report.tail.frames {
        println!("tail-frame\t{}\t{}", report.info.id, frame);
    }
    Ok(())
}

pub(super) fn trim_receipt(item: &TrimReceipt) {
    println!(
        "trim\t{}\t{}\toffset={}\tbytes={}\tdigest={}",
        item.operation, item.volume, item.offset, item.bytes, item.digest,
    );
}

pub(super) fn record(record: &Record) {
    println!(
        "archive-record\t{}\t{}\t{}\t{}\t{}\t{}\tarchived_at={}",
        record.asset,
        record.location,
        record.tier,
        record.length,
        record.digest,
        record.operation,
        record.archived_at,
    );
}

pub(super) fn seal(receipt: &SealReceipt) {
    println!(
        "sealed\t{}\trecords={}\tpublished={}\tmedia_syncs={}\tmetadata_updates={}",
        receipt.volume,
        receipt.records,
        receipt.newly_published,
        receipt.writes.media_syncs,
        receipt.writes.metadata_updates,
    );
}

pub(super) fn entry(item: &Entry) {
    let retention = item.retention();
    println!(
        "catalog\t{}\t{}\t{}\t{}\t{}\toriginal={}\tmoves={}\tarchived_at={}\tretain_until={}",
        item.asset,
        item.preferred().location,
        item.tier,
        item.length,
        item.digest,
        item.original.location,
        item.moves.len(),
        item.archived_at,
        retention.until,
    );
}

pub(super) fn request(item: &Request) {
    println!(
        "request\t{}\t{}\t{}\t{}\t{}\t{}\tsequence={}\tattempts={}{}",
        item.id,
        item.state,
        item.ticket.asset,
        item.ticket.location,
        item.tier,
        item.destination,
        item.sequence,
        item.attempts,
        failure(&item.state),
    );
}

pub(super) fn failure(state: &State) -> String {
    match state {
        State::Failed(message) => format!("\tdetail={}", message.replace(['\t', '\n', '\r'], " ")),
        _ => String::new(),
    }
}

pub(super) fn trace(trace: &Trace, details: bool) {
    if details {
        for event in trace.events() {
            println!("trace\t{event}");
        }
    }
    println!("metrics\t{}", trace.metrics());
}

pub(super) fn delivered(spool: &Spool, receipt: &Delivered) {
    println!(
        "delivery\t{}\t{}\t{}\t{}\t{}\t{}",
        receipt.request,
        receipt.ticket.asset,
        receipt.ticket.location,
        receipt.ticket.length,
        receipt.ticket.digest,
        spool.delivery_path(&receipt.destination).display(),
    );
}

pub(super) fn repair_receipt(item: &Receipt) {
    println!(
        "repair-receipt\t{}\t{}\t{}\t{}\t{}\t{}",
        item.operation,
        item.source.asset,
        item.source.location,
        item.destination.location,
        item.source.length,
        item.source.digest,
    );
}

pub(super) fn retire(plan: &RetirePlan) {
    println!(
        "retire\t{}\teligible={}\tactive_assets={}\tpins={}\tactive_bytes={}\trepairs={}",
        plan.volume,
        plan.can_retire(),
        plan.active_assets.len(),
        plan.outstanding.len(),
        plan.active_bytes,
        plan.repairs.len(),
    );
    for asset in &plan.active_assets {
        println!("blocked-asset\t{asset}");
    }
    for request in &plan.outstanding {
        println!("blocked-request\t{request}");
    }
    for repair in &plan.repairs {
        println!("blocked-repair\t{repair}");
    }
}
