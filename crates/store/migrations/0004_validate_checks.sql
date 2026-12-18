alter table task
    validate constraint task_task_range,
    validate constraint task_try_number_range,
    validate constraint task_losses_range,
    validate constraint task_reschedules_range,
    validate constraint task_length_range;
alter table xcom validate constraint xcom_task_range;
alter table pool validate constraint pool_slots_range;
