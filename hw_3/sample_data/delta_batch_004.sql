-- Демонстрационная дельта для дополнительного пункта «инкрементальное обновление».
-- Это НЕ часть основной выборки ДЗ2: добавляется только на время демонстрации,
-- затем удаляется, витрина пересобирается с --full-refresh.
--
-- Сценарий: пакет batch_004 со срезом 2026-12-22 добавляет один новый белок
-- P450DEMO1 и обновляет keywords у существующего P08684.

insert into stg.snapshots (batch_id, as_of, mode, complete, records_count, sha256)
values ('batch_004', '2026-12-22T00:00:00+00', 'full', true, 103, repeat('b', 64));

insert into ods.change_log (batch_id, accession, operation, old_row_hash, new_row_hash)
values
    ('batch_004', 'P450DEMO1', 'INSERT', null, repeat('d', 64)),
    ('batch_004', 'P08684', 'UPDATE', repeat('f', 64), repeat('e', 64));

insert into dds.protein_history (
    accession, entry_name, protein_name, gene_names, organism, taxon_id,
    sequence_length, mass, sequence, reviewed, is_isoform, ec_numbers, keywords,
    row_hash, source_batch_id, source_updated_at,
    dbt_scd_id, dbt_updated_at, dbt_valid_from, dbt_valid_to
)
values
    (
        'P450DEMO1', 'DEMO1_HUMAN', 'Demo cytochrome P450 (synthetic)', 'CYP999',
        'Homo sapiens', 9606, 500, 57000, repeat('M', 500), true, false,
        '1.14.99.1', 'Demo metabolism, Heme',
        repeat('d', 64), 'batch_004', '2026-12-20T00:00:00+00',
        'demo-b004-P450DEMO1', '2026-12-22T00:00:00', '2026-12-22T00:00:00', null
    ),
    (
        'P08684', 'CP3A4_HUMAN', 'Cytochrome P450 3A4', 'CYP3A4',
        'Homo sapiens', 9606, 502, 57342,
        (select sequence from dds.protein_history where accession = 'P08684' order by dbt_valid_from desc limit 1),
        true, false,
        (select ec_numbers from dds.protein_history where accession = 'P08684' order by dbt_valid_from desc limit 1),
        'Drug metabolism, Demo update',
        repeat('e', 64), 'batch_004', '2026-12-20T00:00:00+00',
        'demo-b004-P08684', '2026-12-22T00:00:00', '2026-12-22T00:00:00', null
    );
