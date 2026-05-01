create index price_ticks_contract_id_created_at_index
on price_ticks (contract_id, created_at);

create index size_ticks_contract_id_created_at_index
on size_ticks (contract_id, created_at);
