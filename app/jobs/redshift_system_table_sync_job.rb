class RedshiftSystemTableSyncJob < WarehouseJob
  queue_as :admin # May require superuser to read pg_table_def table

  # Redshift sizes VARCHAR/CHAR in *bytes*, not characters, and rejects any
  # non-ASCII byte in a fixed-length CHAR ("Invalid ASCII char: e2"). The source
  # system views are more permissive than the tables we copy them into, so every
  # fixed-width CHAR(n) becomes VARCHAR(n * 4) -- 4 being the worst-case UTF-8
  # byte length of a single character, so an n-character value cannot overflow.
  UTF8_MAX_BYTES_PER_CHARACTER = 4
  # Widest VARCHAR Redshift allows.
  MAX_VARCHAR_BYTES = 65_535

  def perform
    error_msgs = []
    table_definitions.each do |table|
      # Catch errors for each table to continue processing other tables
      begin
        setup_instance_variables(table)
        create_target_table
        sync_target_and_source_table_schemas
        convert_source_char_columns
        upsert_data
        update_sync_time
      rescue StandardError => e
        WarehouseAvailability.check_after_error!(e)
        error_msgs << "Error processing table #{table['source_table']}: #{e.message}"
      end
    end
    # Raise an error if any table processing failed
    unless error_msgs.empty?
      raise StandardError, error_msgs.join('; ')
    end
  end

  private

  def dw_connection
    DataWarehouseApplicationRecord.connection
  end

  def table_definitions
    YAML.load_file(config_file_path)['tables']
  end

  def config_file_path
    Rails.root.join('config/redshift_system_tables.yml')
  end

  def setup_instance_variables(table)
    @source_schema = table['source_schema']
    @target_schema = table['target_schema']
    @source_table = table['source_table']
    @target_table = table['target_table']
    @timestamp_column = table['timestamp_column']
    @column_keys = table['column_keys']
    @target_table_with_schema = [@target_schema, @target_table].join('.')
    @source_table_with_schema = [@source_schema, @source_table].join('.')
  end

  def target_table_exists?
    dw_connection.table_exists?(@target_table_with_schema)
  end

  def create_target_table
    return if target_table_exists?

    create_schema_if_not_exists

    columns = fetch_source_columns

    dw_connection.create_table(
      @target_table_with_schema,
      id: false,
    ) do |t|
      columns.each do |column_info|
        column_name, column_data_type = column_info.values_at('column', 'type')

        t.column column_name, redshift_data_type(column_data_type)
      end
    end

    log_info(
      "Created target table #{@target_table}", true,
      target_table: @target_table
    )
  end

  def create_schema_if_not_exists
    build_params = {
      target_schema: @target_schema,
    }

    schema_query = format(<<~SQL.squish, build_params)
      CREATE SCHEMA IF NOT EXISTS %{target_schema}
    SQL

    dw_connection.execute(schema_query)
    log_info("Schema #{@target_schema} created", true)
  rescue ActiveRecord::StatementInvalid => e
    if /unacceptable schema name/i.match?(e.message)
      log_info("Schema #{@target_schema} already created", true)
    else
      log_info(e.message, false)
      raise e
    end
  end

  def sync_target_and_source_table_schemas
    missing_columns = missing_system_table_columns
    return if missing_columns.empty?

    add_column_statements = add_missing_column_statements(missing_columns)
    return if add_column_statements.empty?

    add_column_statements.each do |statement|
      dw_connection.execute(statement)
      log_info("Successfully added column with statement: #{statement}", true)
    end
    log_info(
      "Synchronized schema for #{@target_table}", true,
      added_columns: missing_columns
    )
  end

  def missing_system_table_columns
    query = <<~SQL
      WITH source AS (
        SELECT *
        FROM svv_columns
        WHERE table_name = '#{@source_table}' AND table_schema = '#{@source_schema}'
      ),
      target as (
        SELECT *
        FROM svv_columns
        WHERE table_name = '#{@source_table}' AND table_schema = '#{@target_schema}'
      )
      SELECT src.column_name
      FROM source src
      LEFT JOIN target tgt
      ON tgt.table_name = src.table_name AND tgt.column_name = src.column_name
      WHERE tgt.table_name IS NULL;
    SQL
    result = dw_connection.execute(
      DataWarehouseApplicationRecord.sanitize_sql(query),
    )
    if result.any?
      result.map { |row| row['column_name'] }
    else
      []
    end
  end

  def add_missing_column_statements(missing_columns)
    conn = dw_connection
    by_name = fetch_source_columns.index_by { it['column'] }
    missing_columns.filter_map do |column_name|
      info = by_name[column_name]
      next unless info

      mapped = redshift_data_type(info['type'])
      col_sql = conn.quote_column_name(column_name)
      "ALTER TABLE #{@target_table_with_schema} ADD COLUMN #{col_sql} #{mapped}"
    end
  end

  def fetch_source_columns
    fetch_columns_for_table(@source_schema, @source_table, log_label: @source_table)
  end

  # Deliberately *not* pg_table_def: that view only reports columns for schemas
  # on the connection's search_path, and the production data_warehouse config
  # (config/database.yml) sets no schema_search_path. Reading the target schema
  # through pg_table_def therefore returned zero rows in production, silently
  # turning #convert_source_char_columns into a no-op. svv_columns is not
  # search_path-dependent. (The source schema, pg_catalog, is always implicitly
  # on the search_path, which is why #fetch_source_columns still works.)
  def fetch_target_columns
    unless dw_redshift?
      return fetch_columns_for_table(@target_schema, @target_table, log_label: nil)
    end

    build_params = {
      schema: @target_schema,
      table: @target_table,
    }

    query = format(<<~SQL, build_params)
      SELECT column_name AS "column", data_type AS "type",
             character_maximum_length AS "length"
      FROM svv_columns
      WHERE table_schema = '%{schema}' AND table_name = '%{table}'
      ORDER BY ordinal_position;
    SQL

    dw_connection.exec_query(query).to_a.map do |row|
      { 'column' => row['column'], 'type' => column_type_with_length(row) }
    end
  end

  # svv_columns splits the declared length out of data_type ('character', 1)
  # whereas pg_table_def inlines it ('character(1)'). Normalize to the inlined
  # form so a single type string feeds #redshift_data_type and #source_char_type?.
  def column_type_with_length(row)
    type = row['type'].to_s
    length = row['length']
    return type if length.blank? || type.include?('(')

    "#{type}(#{length})"
  end

  def fetch_columns_for_table(schema, table, log_label: nil)
    build_params = {
      schema: schema,
      table: table,
    }

    if dw_redshift?
      query = format(<<~SQL, build_params)
        SELECT *
        FROM pg_table_def
        WHERE schemaname = '%{schema}' AND tablename = '%{table}';
      SQL
    else
      query = format(<<~SQL, build_params)
        SELECT column_name AS column, data_type AS type
        FROM information_schema.columns
        WHERE table_schema = '%{schema}' AND table_name = '%{table}';
      SQL
    end

    columns = dw_connection.exec_query(query).to_a
    log_info("Columns fetched for #{log_label}", true) if log_label.present? && columns.present?

    columns
  end

  # Redshift cannot ALTER a CHAR column into a VARCHAR in place, so each column
  # is rebuilt: add a widened twin, copy, drop the original, rename the twin.
  # Note this moves the rebuilt column to the end of the table; every query in
  # this job names columns explicitly, so ordinal position is not relied on.
  def convert_source_char_columns
    return unless dw_redshift?
    return unless target_table_exists?

    columns_needing_conversion.each { |col| convert_char_column(col) }
  end

  def columns_needing_conversion
    convertible, unwidenable = fetch_target_columns.
      select { |col| source_char_type?(col['type']) }.
      partition { |col| widenable?(col['type']) }

    unwidenable.each do |col|
      log_info(
        "Skipping column #{col['column']}: cannot widen type #{col['type']}", false,
        target_table: @target_table
      )
    end

    convertible
  end

  # A type whose mapping is still fixed-width cannot be converted: rebuilding the
  # column would leave it matching #source_char_type? again. An earlier
  # implementation re-read the catalog in a loop and so never terminated on one.
  def widenable?(type)
    !source_char_type?(redshift_data_type(type))
  end

  def convert_char_column(col)
    conn = dw_connection
    column_name = col['column']
    desired = redshift_data_type(col['type'])
    tcol = conn.quote_column_name(column_name)
    ttmp = conn.quote_column_name("#{column_name}_ir_tmp")

    # A prior run that died between ADD and RENAME leaves the twin behind, which
    # would make ADD COLUMN collide on every subsequent attempt.
    drop_leftover_temp_column("#{column_name}_ir_tmp")

    conn.execute("ALTER TABLE #{@target_table_with_schema} ADD COLUMN #{ttmp} #{desired}")
    conn.execute("UPDATE #{@target_table_with_schema} SET #{ttmp} = #{tcol}")
    conn.execute("ALTER TABLE #{@target_table_with_schema} DROP COLUMN #{tcol}")
    conn.execute("ALTER TABLE #{@target_table_with_schema} RENAME COLUMN #{ttmp} TO #{tcol}")
    log_info(
      "Converted source column #{column_name} to #{desired}", true,
      target_table: @target_table
    )
  end

  def drop_leftover_temp_column(temp_column_name)
    conn = dw_connection
    return unless conn.column_exists?(@target_table_with_schema, temp_column_name)

    conn.execute(
      "ALTER TABLE #{@target_table_with_schema} " \
      "DROP COLUMN #{conn.quote_column_name(temp_column_name)}",
    )
    log_info(
      "Dropped leftover temp column #{temp_column_name}", true,
      target_table: @target_table
    )
  end

  def source_char_type?(type)
    t = type.to_s
    return false if /\bvarying\b/i.match?(t) || /\bvarchar\b/i.match?(t)
    t.match?(/\A(char|character|bpchar)(\s*\(|$)/i)
  end

  def dw_redshift?
    dw_connection.adapter_name.downcase.include?('redshift')
  end

  def upsert_data
    perform_merge_upsert
  end

  def perform_merge_upsert
    source_columns = fetch_source_columns
    columns = source_columns.map { |col| col['column'] }

    select_columns = source_columns.map do |col|
      column_name = col['column']
      column_type = col['type']
      target_type = redshift_data_type(column_type)

      if target_type != column_type
        "CAST(#{column_name} AS #{target_type}) AS #{column_name}"
      else
        column_name
      end
    end.join(', ')

    update_assignments = columns.map { |col| "#{col} = source.#{col}" }.join(', ')
    insert_columns = columns.join(', ')
    insert_values = columns.map { |col| "source.#{col}" }.join(', ')
    on_conditions = @column_keys.map do |key|
      "#{@source_table}.#{key} = source.#{key}"
    end.join(' AND ')
    partition_by = @column_keys.map { |key| "#{@source_table}.#{key}" }.join(', ')

    build_params = {
      target_table_with_schema: @target_table_with_schema,
      source_table: @source_table,
      select_columns: select_columns,
      on_conditions: on_conditions,
      timestamp_column: @timestamp_column,
      update_assignments: update_assignments,
      insert_columns: insert_columns,
      insert_values: insert_values,
      partition_by: partition_by,
    }

    merge_query = format(<<~SQL.squish, build_params)
      MERGE INTO %{target_table_with_schema}
      USING(
        SELECT *
        FROM (
            SELECT %{select_columns}, ROW_NUMBER() OVER (PARTITION BY %{partition_by}) AS row_num
            FROM %{source_table}
        )
        WHERE row_num = 1
      ) AS source
      ON %{on_conditions}
      WHEN MATCHED THEN
        UPDATE SET %{update_assignments}
      WHEN NOT MATCHED THEN
        INSERT (%{insert_columns})
        VALUES (%{insert_values});
    SQL

    log_info("Merge query #{@source_table}", true, merge_query: merge_query)
    dw_connection.execute(merge_query)
    log_info("MERGE executed for #{@target_table_with_schema}", true)
  end

  def fetch_last_sync_time
    sync_metadata = SystemTablesSyncMetadata.find_by(table_name: @target_table)
    sync_metadata&.last_sync_time || (Time.zone.now - 6.days)
  end

  def update_sync_time
    sync_metadata = SystemTablesSyncMetadata.find_or_initialize_by(table_name: @target_table)
    sync_metadata.last_sync_time = Time.zone.now
    sync_metadata.save!
  end

  def redshift_data_type(data_type)
    type = data_type.to_s
    case type
    when 'json', 'jsonb', 'array'
      'super'
    when 'text'
      'VARCHAR(MAX)'
    when /\A(?:character\s+varying|varchar)\b/i
      # Already variable-width, so the declared byte length is kept as-is.
      "VARCHAR(#{type[/\d+/] || 'MAX'})"
    when /\A(?:character|char|bpchar)\b/i
      "VARCHAR(#{varchar_bytes_for_fixed_char(type[/\d+/])})"
    else
      data_type
    end
  end

  # CHAR(n) holds n characters; the equivalent VARCHAR must be sized in bytes,
  # so n is scaled by the worst-case UTF-8 encoding. Without this a CHAR(1)
  # holding a multi-byte character (an em dash, a curly quote) would merely
  # trade "Invalid ASCII char" for "value too long for type character varying".
  def varchar_bytes_for_fixed_char(length)
    return 'MAX' if length.blank?

    [length.to_i * UTF8_MAX_BYTES_PER_CHARACTER, MAX_VARCHAR_BYTES].min
  end

  def log_info(message, success, additional_info = {})
    Rails.logger.info(
      {
        job: self.class.name,
        success: success,
        message: message,
      }.merge(additional_info).to_json,
    )
  end
end
