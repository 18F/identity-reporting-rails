#!/usr/bin/env ruby
# Manual companion to identity-devops/bin/data-warehouse/export-historical-events.py.
require 'aws-sdk-s3'
require 'aws-sdk-sts'
require 'active_support'
require 'active_support/time'
require 'csv'
require 'digest'
require 'json'
require 'optparse'
require 'securerandom'
require 'tempfile'
require 'time'
require 'zlib'

class HistoricalEventsBackfill
  TARGET = 'logs.historical_events'.freeze
  MAX_RECORD_BYTES = 4 * 1024 * 1024
  RECORD_START = /\A(\d{13}|\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)?)[ \t]/

  def initialize(inventory:, s3: nil, connection: nil, bucket: nil, iam_role: nil,
                 replace_window: false, chunk_bytes: 64 * 1024 * 1024)
    @s3, @connection, @bucket, @inventory = s3, connection, bucket, inventory
    @iam_role, @replace_window, @chunk_bytes = iam_role, replace_window, chunk_bytes
    @counts = Hash.new(0)
    @manifest_entries = []
    if inventory['raw_prefix']
      run = inventory.fetch('raw_prefix').split('/raw/').first
      @run_prefix = "#{run}/prepared/#{SecureRandom.hex(16)}"
    end
  end

  def self.validate_inventory!(inventory, environment:, region:, source_account:)
    expected = {
      'version' => 1,
      'environment' => environment,
      'region' => region,
      'source_account' => source_account,
      'source_bucket' => "login-gov-analytics-export-#{environment}-#{source_account}-#{region}",
      'log_group' => "#{environment}_/srv/idp/shared/log/events.log",
    }
    raise 'Inventory source does not match arguments' unless expected.all? do |key, value|
      inventory[key] == value
    end
    start_ms, end_ms = inventory.values_at('start_ms', 'end_ms')
    unless start_ms.is_a?(Integer) && end_ms.is_a?(Integer) && start_ms >= 0 && start_ms < end_ms
      raise 'Invalid inventory time window'
    end
    prefix = inventory.fetch('raw_prefix')
    run = "historical-backfill/#{environment}/#{start_ms}-#{end_ms}/"
    pattern = %r{\A#{Regexp.escape(run)}[0-9a-f]{32}/raw/[a-zA-Z0-9-]+/\z}
    raise 'Invalid inventory prefix' unless pattern.match?(prefix)
    objects = inventory.fetch('objects')
    raise 'Invalid inventory objects' unless objects.is_a?(Array)
    keys = objects.map do |object|
      key, stream, size, etag = object.values_at('key', 'log_stream', 'size', 'etag')
      unless stream.is_a?(String) && !stream.empty? && key.is_a?(String) &&
             key.start_with?("#{prefix}#{stream}/") && key.end_with?('.gz') &&
             size.is_a?(Integer) && size.positive? && etag.is_a?(String) && !etag.empty?
        raise 'Invalid inventory object'
      end
      key
    end
    raise 'Duplicate inventory object' unless keys.uniq.length == keys.length
  end

  def log(message)
    puts "#{Time.current.utc.iso8601} AI-assisted backfill: #{message}"
  end

  def verify_replication!
    @inventory.fetch('objects').each do |object|
      head = @s3.head_object(bucket: @bucket, key: object.fetch('key'))
      unless head.content_length == object.fetch('size') && head.etag == object.fetch('etag')
        raise 'Replicated object does not match inventory; retry after replication completes'
      end
    end
  end

  def self.timestamp(value)
    return Time.find_zone!('UTC').at(Rational(value.to_i, 1000)).utc if /\A\d{13}\z/.match?(value)
    normalized = value.sub(' ', 'T')
    normalized += 'Z' unless /(?:Z|\+00:00)\z/.match?(normalized)
    Time.iso8601(normalized).utc
  end

  # Native exports prefix each message with a timestamp. Keep multiline messages
  # together and remove only the export's terminal record separator.
  def each_export_record(io)
    stamp = nil
    message = +''
    io.each_line("\n", MAX_RECORD_BYTES + 1) do |line|
      match = RECORD_START.match(line)
      if match
        yield stamp, message.delete_suffix("\n") if stamp
        stamp = self.class.timestamp(match[1])
        message = line.byteslice(match[0].bytesize..)
      else
        raise 'Unrecognized CloudWatch export record format' unless stamp
        message << line
      end
      raise 'Export record exceeds 4 MiB' if message.bytesize > MAX_RECORD_BYTES
    end
    yield stamp, message.delete_suffix("\n") if stamp
  end

  # Matches transform_cw_logs.py: SHA1(timestamp + original message), then UUID
  # version/variant bits (not Ruby's namespaced UUIDv5).
  def self.fallback_id(timestamp, message)
    bytes = Digest::SHA1.digest(timestamp + message).bytes.first(16)
    bytes[6] = (bytes[6] & 15) | 80
    bytes[8] = (bytes[8] & 63) | 128
    hex = bytes.pack('C*').unpack1('H*')
    [hex[0, 8], hex[8, 4], hex[12, 4], hex[16, 4], hex[20, 12]].join('-')
  end

  def csv_record(stamp, message)
    @counts[:input_records] += 1
    milliseconds = stamp.to_r * 1000
    unless milliseconds >= @inventory.fetch('start_ms') && milliseconds < @inventory.fetch('end_ms')
      @counts[:outside_window] += 1
      return
    end
    # Deliberately the same exact prefix check as the live transformer.
    unless message.start_with?('{"')
      @counts[:filtered_messages] += 1
      return
    end
    text_timestamp = stamp.strftime('%Y-%m-%dT%H:%M:%S.%6NZ')
    begin
      parsed = JSON.parse(message)
    rescue JSON::ParserError
      # The live flow ultimately fails COPY for this case. Fail before touching
      # the destination and do not include message contents in the error.
      raise 'Invalid JSON in an accepted event record', cause: nil
    end
    unless parsed.key?('id')
      parsed['id'] = self.class.fallback_id(text_timestamp, message)
      @counts[:generated_ids] += 1
    end
    unless parsed['id'].is_a?(String) && !parsed['id'].empty?
      raise 'Event id must be a nonempty string'
    end
    row = CSV.generate_line(
      [text_timestamp, JSON.generate(parsed, ascii_only: true)], row_sep: "\r\n"
    )
    raise 'CSV record exceeds COPY row limit' if row.bytesize > MAX_RECORD_BYTES
    @counts[:accepted_records] += 1
    row
  end

  def open_chunk
    @chunk = Tempfile.new(['historical-events-', '.csv.gz'])
    @chunk.binmode
    @gzip = Zlib::GzipWriter.new(@chunk)
    @gzip.write("cloudwatch_timestamp,message\r\n")
    @written_bytes = 0
  end

  def upload_chunk
    return unless @chunk
    @gzip.finish
    @chunk.flush
    @chunk.rewind
    key = format('%s/%06d.csv.gz', @run_prefix, @manifest_entries.length)
    @s3.put_object(bucket: @bucket, key: key, body: @chunk)
    @manifest_entries << { url: "s3://#{@bucket}/#{key}", mandatory: true }
    @chunk.close!
    @chunk = @gzip = nil
  end

  def convert_object(object)
    unless object.fetch('log_stream').start_with?('idp-i-', 'worker-i-')
      @counts[:filtered_stream_files] += 1
      return
    end
    Tempfile.create(['historical-source-', '.gz']) do |file|
      @s3.get_object(
        bucket: @bucket, key: object.fetch('key'), if_match: object.fetch('etag'),
        response_target: file.path
      )
      Zlib::GzipReader.open(file.path) do |reader|
        each_export_record(reader) do |stamp, message|
          row = csv_record(stamp, message)
          next unless row
          open_chunk unless @chunk
          @gzip.write(row)
          @written_bytes += row.bytesize
          upload_chunk if @written_bytes >= @chunk_bytes
        end
      end
    end
  end

  def prepare_files
    @inventory.fetch('objects').each { |object| convert_object(object) }
    upload_chunk
    raise 'No accepted events; destination was not changed' if @manifest_entries.empty?
    key = "#{@run_prefix}/manifest.json"
    @s3.put_object(
      bucket: @bucket, key: key, body: JSON.generate(entries: @manifest_entries),
      content_type: 'application/json'
    )
    log("prepared=#{@counts.to_json} manifest=s3://#{@bucket}/#{key}")
    "s3://#{@bucket}/#{key}"
  ensure
    begin
      @gzip&.close
    ensure
      @chunk&.close!
      @chunk = @gzip = nil
    end
  end

  def column_signature(table)
    name = @connection.quote(table)
    @connection.exec_query(<<~SQL).to_a
      SELECT column_name, data_type, character_maximum_length,
             numeric_precision, numeric_scale, is_nullable, column_default
      FROM information_schema.columns
      WHERE table_schema = 'logs' AND table_name = #{name}
      ORDER BY ordinal_position
    SQL
  end

  def ensure_target!
    source = column_signature('events')
    raise 'logs.events does not exist or is not visible' if source.empty?
    target = column_signature('historical_events')
    if target.empty?
      @connection.execute("CREATE TABLE #{TARGET} (LIKE logs.events INCLUDING DEFAULTS)")
      target = column_signature('historical_events')
    end
    raise 'historical_events columns differ from logs.events' unless source == target
    expected = ['message', 'cloudwatch_timestamp'] +
               LogsColumnExtractorJob::COLUMN_MAPPING.fetch(:unextracted_events).
                 map { |column| column.fetch(:column) }
    unless source.map { |column| column.fetch('column_name') }.sort == expected.sort
      raise 'logs.events columns differ from the live extractor mapping'
    end
    ensure_sort_key! if @connection.adapter_name.downcase.include?('redshift')
  end

  def ensure_sort_key!
    columns = @connection.exec_query(<<~SQL).to_a
      SELECT column_name, sortkey FROM svv_redshift_columns
      WHERE database_name = current_database()
        AND schema_name = 'logs' AND table_name = 'historical_events'
    SQL
    raise 'Cannot inspect historical_events sort key' if columns.empty?
    keys = columns.select { |column| column.fetch('sortkey').to_i != 0 }
    return if keys.length == 1 && keys.first.fetch('column_name') == 'cloudwatch_timestamp' &&
              keys.first.fetch('sortkey').to_i == 1
    @connection.execute("ALTER TABLE #{TARGET} ALTER SORTKEY (cloudwatch_timestamp)")
  end

  def extracted_select
    extractor = LogsColumnExtractorJob.new
    # Reuse the live job's complete SELECT/casting logic without running its
    # scheduled perform method or touching logs.unextracted_events.
    extractor.instance_variable_set(
      :@column_map, LogsColumnExtractorJob::COLUMN_MAPPING.fetch(:unextracted_events)
    )
    extractor.select_message_fields
  end

  def stage(manifest)
    @connection.execute(<<~SQL)
      CREATE TEMP TABLE historical_raw (cloudwatch_timestamp TIMESTAMP, message SUPER)
    SQL
    @connection.execute(<<~SQL)
      COPY historical_raw (cloudwatch_timestamp, message)
      FROM #{@connection.quote(manifest)}
      IAM_ROLE #{@connection.quote(@iam_role)}
      CSV GZIP MANIFEST IGNOREHEADER 1 TIMEFORMAT 'auto'
    SQL
    count = @connection.select_value('SELECT COUNT(*) FROM historical_raw').to_i
    raise 'COPY count differs from accepted record count' unless count == @counts[:accepted_records]
    outside_window = @connection.select_value(<<~SQL).to_i
      SELECT COUNT(*) FROM historical_raw
      WHERE cloudwatch_timestamp IS NULL OR NOT (#{window_predicate})
    SQL
    raise 'Prepared records fall outside the requested window' if outside_window.positive?
    @connection.execute(<<~SQL)
      CREATE TEMP TABLE historical_extracted AS
      #{extracted_select} FROM historical_raw
    SQL
  end

  def window_predicate(qualifier = '')
    start_time = Time.find_zone!('UTC').at(Rational(@inventory.fetch('start_ms'), 1000)).utc
    end_time = Time.find_zone!('UTC').at(Rational(@inventory.fetch('end_ms'), 1000)).utc
    column = "#{qualifier}cloudwatch_timestamp"
    "#{column} >= #{@connection.quote(start_time.iso8601(6))}::timestamp " \
      "AND #{column} < #{@connection.quote(end_time.iso8601(6))}::timestamp"
  end

  def replace_or_insert
    columns = ['message', 'cloudwatch_timestamp'] +
              LogsColumnExtractorJob::COLUMN_MAPPING.fetch(:unextracted_events).
                map { |column| column.fetch(:column) }
    column_list = columns.map { |column| @connection.quote_column_name(column) }.join(', ')
    @connection.transaction do
      @connection.execute("LOCK TABLE #{TARGET}")
      existing = @connection.select_value(
        "SELECT COUNT(*) FROM #{TARGET} WHERE #{window_predicate}",
      ).to_i
      if existing.positive? && !@replace_window
        raise 'Window already contains rows; use --replace-window to replay'
      end
      @connection.execute("DELETE FROM #{TARGET} WHERE #{window_predicate}") if @replace_window
      @connection.execute(<<~SQL)
        INSERT INTO #{TARGET} (#{column_list})
        SELECT #{column_list} FROM historical_extracted ORDER BY cloudwatch_timestamp, id
      SQL
      count = @connection.select_value(
        "SELECT COUNT(*) FROM #{TARGET} WHERE #{window_predicate}",
      ).to_i
      raise 'Target count mismatch; rolling back' unless count == @counts[:accepted_records]
    end
    log("committed table=#{TARGET} counts=#{@counts.to_json}")
  end

  def load_database(manifest, accepted_records)
    unless @connection.adapter_name.downcase.include?('redshift')
      raise 'Run this loader against Redshift'
    end
    @counts[:accepted_records] = accepted_records
    stage(manifest)
    ensure_target!
    replace_or_insert
  end

  # Paste the printed call into the matching instance's Rails console. This path
  # uses only the database connection; Redshift itself accesses S3 for COPY.
  def self.load_prepared(environment:, region:, analytics_account:, manifest:, start_ms:, end_ms:,
                         accepted_records:, iam_role: nil, replace_window: false)
    validate_destination!(environment, region, analytics_account)
    unless start_ms.is_a?(Integer) && end_ms.is_a?(Integer) && start_ms >= 0 && start_ms < end_ms &&
           accepted_records.is_a?(Integer) && accepted_records.positive? &&
           [true, false].include?(replace_window)
      raise ArgumentError, 'Invalid prepared window, row count, or replay option'
    end
    bucket = import_bucket(environment, analytics_account, region)
    prefix = "s3://#{bucket}/historical-backfill/#{environment}/#{start_ms}-#{end_ms}/"
    pattern = %r{\A#{Regexp.escape(prefix)}[0-9a-f]{32}/prepared/[0-9a-f]{32}/manifest\.json\z}
    unless manifest.is_a?(String) && pattern.match?(manifest)
      raise ArgumentError, 'Manifest does not match destination and window'
    end
    role = copy_role(environment, analytics_account, iam_role)
    unless Identity::Hostdata.env == environment && IdentityConfig.store.aws_region == region
      raise 'Run on the analytics instance for the specified environment and region'
    end
    new(
      inventory: { 'start_ms' => start_ms, 'end_ms' => end_ms },
      connection: DataWarehouseApplicationRecord.connection,
      iam_role: role, replace_window: replace_window
    ).load_database(manifest, accepted_records)
  end

  def self.validate_destination!(environment, region, account)
    unless /\A[a-z][a-z0-9-]*\z/.match?(environment) &&
           /\A[a-z]{2}(?:-[a-z]+)+-\d\z/.match?(region) && /\A\d{12}\z/.match?(account)
      raise ArgumentError, 'Invalid environment, region, or analytics account'
    end
  end

  def self.import_bucket(environment, account, region)
    "login-gov-redshift-import-#{environment}-#{account}-#{region}"
  end

  def self.copy_role(environment, account, override = nil)
    role = override || "arn:aws:iam::#{account}:role/#{environment}-redshift-iam-role"
    unless %r{\Aarn:aws:iam::#{account}:role/[\w+=,.@/-]+\z}.match?(role)
      raise ArgumentError, 'Invalid COPY role for analytics account'
    end
    role
  end

  def self.options(argv)
    values = { chunk_mib: 64 }
    parser = OptionParser.new do |opts|
      opts.banner = 'bundle exec ruby scripts/load_historical_events.rb [options]'
      opts.separator 'Prepares S3 files only; prints a Rails console call for the database load.'
      %w[environment region source-account analytics-account inventory-key iam-role].each do |name|
        opts.on("--#{name} VALUE") { |value| values[name.tr('-', '_').to_sym] = value }
      end
      opts.on('--chunk-mib N', Integer) { |value| values[:chunk_mib] = value }
      opts.on('--help') do
        puts opts
        exit
      end
    end
    parser.parse!(argv)
    required = %i[environment region inventory_key]
    unless required.all? { |key| values[key] }
      raise ArgumentError, 'Missing required options; use --help'
    end
    raise ArgumentError, 'Unexpected arguments' unless argv.empty?
    valid_accounts = %i[source_account analytics_account].all? do |key|
      values[key].nil? || /\A\d{12}\z/.match?(values[key])
    end
    unless /\A[a-z][a-z0-9-]*\z/.match?(values[:environment]) &&
           /\A[a-z]{2}(?:-[a-z]+)+-\d\z/.match?(values[:region]) &&
           valid_accounts &&
           values[:inventory_key].start_with?('historical-backfill/') &&
           values[:chunk_mib].between?(1, 512)
      raise ArgumentError, 'Invalid source/destination arguments or chunk size'
    end
    values
  end

  def self.main(argv)
    args = options(argv)
    client_options = {
      region: args[:region], retry_limit: 4, http_open_timeout: 10, http_read_timeout: 60
    }
    account = Aws::STS::Client.new(**client_options).get_caller_identity.account
    if args[:analytics_account] && args[:analytics_account] != account
      raise 'Credentials do not match --analytics-account'
    end
    validate_destination!(args[:environment], args[:region], account)
    role = copy_role(args[:environment], account, args[:iam_role])
    s3 = Aws::S3::Client.new(**client_options)
    bucket = import_bucket(args[:environment], account, args[:region])
    s3.head_bucket(bucket: bucket, expected_bucket_owner: account)
    inventory = JSON.parse(s3.get_object(bucket: bucket, key: args[:inventory_key]).body.read)
    source_account = args[:source_account] || inventory.fetch('source_account')
    raise 'Invalid inventory source account' unless /\A\d{12}\z/.match?(source_account)
    validate_inventory!(
      inventory,
      environment: args[:environment], region: args[:region], source_account: source_account,
    )
    preparer = new(
      s3: s3, bucket: bucket, inventory: inventory, chunk_bytes: args[:chunk_mib] * 1024 * 1024,
    )
    preparer.verify_replication!
    manifest = preparer.prepare_files
    prepared = {
      environment: args[:environment],
      region: args[:region],
      analytics_account: account,
      manifest: manifest,
      start_ms: inventory.fetch('start_ms'),
      end_ms: inventory.fetch('end_ms'),
      accepted_records: preparer.accepted_records,
      iam_role: role,
    }
    puts 'Paste into the matching analytics Rails console after loading this class:'
    puts "HistoricalEventsBackfill.load_prepared(**#{prepared.inspect})"
    prepared
  end

  def accepted_records
    @counts[:accepted_records]
  end
end

# Rails runner loads the script with its filename as $PROGRAM_NAME.
HistoricalEventsBackfill.main(ARGV) if $PROGRAM_NAME == __FILE__
