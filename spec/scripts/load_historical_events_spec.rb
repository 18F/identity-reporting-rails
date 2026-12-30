require 'rails_helper'
require_relative '../../scripts/load_historical_events'

RSpec.describe HistoricalEventsBackfill do
  let(:s3) { Aws::S3::Client.new(stub_responses: true) }
  let(:connection) { DataWarehouseApplicationRecord.connection }
  let(:inventory) do
    {
      'start_ms' => 1704067200000,
      'end_ms' => 1704067201000,
      'raw_prefix' => 'historical-backfill/example/window/run/raw/task/',
      'objects' => [],
    }
  end
  let(:loader) do
    described_class.new(
      s3: s3, connection: connection, bucket: 'example-bucket', inventory: inventory,
      iam_role: 'arn:aws:iam::111111111111:role/example'
    )
  end

  describe 'compatibility with the live transformer' do
    let(:stamp) { Time.iso8601('2024-01-01T00:00:00.123Z') }

    it 'matches the ID and message produced by transform_cw_logs.py' do
      row = CSV.parse_line(loader.csv_record(stamp, '{"name":"example"}'))
      expect(row).to eq(
        [
          '2024-01-01T00:00:00.123000Z',
          '{"name":"example","id":"71fc8e8c-eb1d-5fb5-95d2-dbea0a787bf4"}',
        ],
      )
    end

    it 'hashes original UTF-8 bytes before compacting and escaping JSON' do
      message = '{"name":"café","properties":{"value":"quote \\" and \\n"}}'
      row = CSV.parse_line(loader.csv_record(stamp, message))
      expect(JSON.parse(row[1]).fetch('id')).to eq('a21c985f-3c18-5ddb-84af-18da59035ef2')
      expect(row[1]).to include('caf\\u00e9')
    end

    it 'preserves an existing application event id' do
      row = CSV.parse_line(loader.csv_record(stamp, '{"id":"existing-id","name":"example"}'))
      expect(JSON.parse(row[1]).fetch('id')).to eq('existing-id')
    end

    it 'uses the same exact JSON prefix filter' do
      ['plain text', ' {"id":"example"}', '{}', '[1]'].each do |message|
        expect(loader.csv_record(stamp, message)).to be_nil
      end
    end

    it 'rejects malformed accepted messages without exposing message content' do
      expect { loader.csv_record(stamp, '{"invalid-sensitive-example') }.
        to raise_error('Invalid JSON in an accepted event record')
    end

    it 'does not regenerate present but invalid IDs' do
      expect { loader.csv_record(stamp, '{"id":null}') }.
        to raise_error('Event id must be a nonempty string')
    end

    it 'includes the start and excludes the end of the requested window' do
      message = '{"id":"example"}'
      expect(loader.csv_record(Time.iso8601('2024-01-01T00:00:00Z'), message)).not_to be_nil
      expect(loader.csv_record(Time.iso8601('2024-01-01T00:00:01Z'), message)).to be_nil
    end

    it 'matches the live SQL extraction, including nested fields and casts' do
      job = LogsColumnExtractorJob.new
      job.instance_variable_set(
        :@column_map, LogsColumnExtractorJob::COLUMN_MAPPING[:unextracted_events]
      )
      expect(loader.extracted_select).to eq(job.select_message_fields)
    end
  end

  describe 'native export parsing' do
    it 'accepts epoch milliseconds and UTC text timestamps while preserving message whitespace' do
      input = StringIO.new(
        "1704067200123 {\"id\":\"first\"}\n" \
        "2024-01-01 00:00:00.456 {\"id\":\"second\",\n\"name\":\"example\"}\n",
      )
      records = []
      loader.each_export_record(input) { |time, message| records << [time.iso8601(3), message] }
      expect(records).to eq(
        [
          ['2024-01-01T00:00:00.123Z', '{"id":"first"}'],
          ['2024-01-01T00:00:00.456Z', "{\"id\":\"second\",\n\"name\":\"example\"}"],
        ],
      )
    end

    it 'fails on an unknown format instead of silently skipping input' do
      expect { loader.each_export_record(StringIO.new('unexpected')) { |_, _| } }.
        to raise_error('Unrecognized CloudWatch export record format')
    end
  end

  describe 'inventory validation' do
    let(:valid_inventory) do
      inventory.merge(
        'version' => 1,
        'environment' => 'example',
        'region' => 'us-west-2',
        'source_account' => '111111111111',
        'source_bucket' => 'login-gov-analytics-export-example-111111111111-us-west-2',
        'log_group' => 'example_/srv/idp/shared/log/events.log',
        'raw_prefix' => "historical-backfill/example/1704067200000-1704067201000/" \
                        "#{'a' * 32}/raw/task/",
      )
    end

    def validate_inventory(value)
      described_class.validate_inventory!(
        value, environment: 'example', region: 'us-west-2', source_account: '111111111111'
      )
    end

    it 'accepts the export inventory contract' do
      expect { validate_inventory(valid_inventory) }.not_to raise_error
    end

    it 'rejects another environment or an object outside the run prefix' do
      expect { validate_inventory(valid_inventory.merge('environment' => 'other')) }.
        to raise_error(/does not match/)
      valid_inventory['objects'] = [
        {
          'key' => 'unrelated/idp-i-example/000.gz',
          'size' => 20,
          'etag' => '"etag"',
          'log_stream' => 'idp-i-example',
        },
      ]
      expect { validate_inventory(valid_inventory) }.to raise_error(/Invalid inventory object/)
    end
  end

  describe 'staging validation' do
    it 'stops when COPY loaded fewer records than conversion produced' do
      database = instance_double(ActiveRecord::ConnectionAdapters::PostgreSQLAdapter)
      allow(loader).to receive(:extracted_select).and_return('SELECT message, cloudwatch_timestamp')
      loader.instance_variable_set(:@connection, database)
      loader.instance_variable_get(:@counts)[:accepted_records] = 2
      allow(database).to receive(:execute)
      allow(database).to receive(:quote) { |value| "'#{value}'" }
      allow(database).to receive(:select_value).with('SELECT COUNT(*) FROM historical_raw').
        and_return(1)
      expect(database).not_to receive(:transaction)
      expect { loader.stage('s3://example/manifest.json') }.
        to raise_error('COPY count differs from accepted record count')
    end

    it 'rejects prepared rows outside the declared window before target writes' do
      database = instance_double(ActiveRecord::ConnectionAdapters::PostgreSQLAdapter)
      loader.instance_variable_set(:@connection, database)
      loader.instance_variable_get(:@counts)[:accepted_records] = 2
      allow(database).to receive(:execute)
      allow(database).to receive(:quote) { |value| "'#{value}'" }
      allow(database).to receive(:select_value).with('SELECT COUNT(*) FROM historical_raw').
        and_return(2)
      allow(database).to receive(:select_value).with(/cloudwatch_timestamp IS NULL/).and_return(1)
      expect(loader).not_to receive(:ensure_target!)
      expect { loader.stage('s3://example/manifest.json') }.
        to raise_error('Prepared records fall outside the requested window')
    end
  end

  describe 'separate preparation and database loading' do
    let(:run_prefix) do
      "historical-backfill/example/1704067200000-1704067201000/#{'a' * 32}"
    end
    let(:prepared) do
      {
        environment: 'example',
        region: 'us-west-2',
        analytics_account: '111111111111',
        manifest: "s3://login-gov-redshift-import-example-111111111111-us-west-2/" \
                  "#{run_prefix}/prepared/#{'b' * 32}/manifest.json",
        start_ms: 1704067200000,
        end_ms: 1704067201000,
        accepted_records: 2,
      }
    end

    it 'prepares files without a database connection or instance environment' do
      source = StringIO.new
      writer = Zlib::GzipWriter.new(source)
      writer.write("1704067200123 {\"id\":\"first\"}\n")
      writer.finish
      raw_prefix = "#{run_prefix}/raw/task/"
      complete_inventory = inventory.merge(
        'version' => 1, 'environment' => 'example', 'region' => 'us-west-2',
        'source_account' => '222222222222',
        'source_bucket' => 'login-gov-analytics-export-example-222222222222-us-west-2',
        'log_group' => 'example_/srv/idp/shared/log/events.log', 'raw_prefix' => raw_prefix,
        'objects' => [{
          'key' => "#{raw_prefix}idp-i-example/000.gz",
          'size' => source.string.bytesize,
          'etag' => '"example"',
          'log_stream' => 'idp-i-example',
        }]
      )
      sts = Aws::STS::Client.new(stub_responses: true)
      sts.stub_responses(:get_caller_identity, account: '111111111111')
      allow(Aws::STS::Client).to receive(:new).and_return(sts)
      allow(Aws::S3::Client).to receive(:new).and_return(s3)
      s3.stub_responses(:head_bucket, {})
      s3.stub_responses(:head_object, content_length: source.string.bytesize, etag: '"example"')
      s3.stub_responses(
        :get_object, [{ body: JSON.generate(complete_inventory) }, { body: source.string }]
      )
      expect(DataWarehouseApplicationRecord).not_to receive(:connection)
      expect(Identity::Hostdata).not_to receive(:env)
      result = described_class.main(
        ['--environment', 'example', '--region', 'us-west-2',
         '--inventory-key', "#{run_prefix}/inventory.json"],
      )
      expect(result[:accepted_records]).to eq(1)
      expect(result[:analytics_account]).to eq('111111111111')
      expect(result[:iam_role]).to eq('arn:aws:iam::111111111111:role/example-redshift-iam-role')
      expect(result[:manifest]).to include("#{run_prefix}/prepared/")
    end

    it 'loads via the database without constructing an AWS client' do
      allow(Identity::Hostdata).to receive(:env).and_return('example')
      allow(IdentityConfig.store).to receive(:aws_region).and_return('us-west-2')
      database = double('Redshift connection', adapter_name: 'Redshift')
      allow(DataWarehouseApplicationRecord).to receive(:connection).and_return(database)
      expect(Aws::S3::Client).not_to receive(:new)
      expect(Aws::STS::Client).not_to receive(:new)
      allow(database).to receive(:quote) { |value| "'#{value}'" }
      allow(database).to receive(:select_value).and_return(0)
      allow(database).to receive(:select_value).with('SELECT COUNT(*) FROM historical_raw').
        and_return(2)
      expect(database).to receive(:execute).with(/CREATE TEMP TABLE historical_raw/).ordered
      expect(database).to receive(:execute).with(/COPY historical_raw.*GZIP MANIFEST/m).ordered
      expect(database).to receive(:execute).with(/CREATE TEMP TABLE historical_extracted/).ordered
      # Stop at target schema validation: all prior statements use only SQL.
      allow(database).to receive(:exec_query).and_return([])
      expect { described_class.load_prepared(**prepared) }.
        to raise_error('logs.events does not exist or is not visible')
    end

    it 'rejects a different bucket, window or invalid count before connecting' do
      expect(DataWarehouseApplicationRecord).not_to receive(:connection)
      expect { described_class.load_prepared(**prepared.merge(accepted_records: 0)) }.
        to raise_error(ArgumentError, /row count/)
      expect { described_class.load_prepared(**prepared.merge(start_ms: 1704067200001)) }.
        to raise_error(ArgumentError, /Manifest/)
      expect { described_class.load_prepared(**prepared.merge(analytics_account: '222222222222')) }.
        to raise_error(ArgumentError, /Manifest/)
    end
  end

  describe 'replication and compressed conversion' do
    let(:object) do
      {
        'key' => 'raw/task/idp-i-example/000.gz',
        'size' => 20,
        'etag' => '"example"',
        'log_stream' => 'idp-i-example',
      }
    end

    it 'requires every inventoried object, even when the inventory has already arrived' do
      inventory['objects'] = [object]
      s3.stub_responses(:head_object, 'NotFound')
      expect { loader.verify_replication! }.to raise_error(Aws::S3::Errors::NotFound)
      expect(s3.api_requests.map { |request| request[:operation_name] }).to eq([:head_object])
    end

    it 'rejects a replica whose size or ETag differs' do
      inventory['objects'] = [object]
      s3.stub_responses(:head_object, content_length: 20, etag: '"different"')
      expect { loader.verify_replication! }.to raise_error(/does not match inventory/)
    end

    it 'excludes non-idp and non-worker streams before downloading' do
      loader.convert_object(object.merge('log_stream' => 'other-i-example'))
      expect(s3.api_requests).to be_empty
    end

    it 'round trips gzip exports to bounded CSV gzip files and a mandatory manifest' do
      inventory['objects'] = [object]
      loader.instance_variable_set(:@chunk_bytes, 1)
      source = StringIO.new
      writer = Zlib::GzipWriter.new(source)
      writer.write("1704067200123 {\"id\":\"first\"}\n1704067200456 {\"id\":\"second\"}\n")
      writer.finish
      s3.stub_responses(:get_object, body: source.string)
      uploaded = {}
      allow(s3).to receive(:put_object) do |args|
        body = args.fetch(:body)
        uploaded[args.fetch(:key)] = body.respond_to?(:read) ? body.read : body
      end
      loader.prepare_files
      csv_files = uploaded.select { |key, _| key.end_with?('.csv.gz') }
      expect(csv_files.length).to eq(2)
      ids = csv_files.values.flat_map do |compressed|
        csv = Zlib::GzipReader.new(StringIO.new(compressed)).read
        CSV.parse(csv, headers: true).map { |row| JSON.parse(row['message']).fetch('id') }
      end
      expect(ids).to eq(['first', 'second'])
      manifest = JSON.parse(uploaded.find { |key, _| key.end_with?('manifest.json') }.last)
      expect(manifest['entries'].map { |entry| entry['mandatory'] }).to eq([true, true])
    end
  end

  describe 'sort key configuration' do
    let(:database) { double('Redshift metadata connection') }

    before { loader.instance_variable_set(:@connection, database) }

    it 'does not alter an already inherited timestamp sort key' do
      columns = [
        { 'column_name' => 'message', 'sortkey' => 0 },
        { 'column_name' => 'cloudwatch_timestamp', 'sortkey' => 1 },
      ]
      allow(database).to receive(:exec_query).with(/svv_redshift_columns/).and_return(columns)
      expect(database).not_to receive(:execute)
      2.times { loader.ensure_sort_key! }
    end

    it 'sets the timestamp sort key when it is different' do
      columns = [
        { 'column_name' => 'id', 'sortkey' => 1 },
        { 'column_name' => 'cloudwatch_timestamp', 'sortkey' => 0 },
      ]
      allow(database).to receive(:exec_query).with(/svv_redshift_columns/).and_return(columns)
      expect(database).to receive(:execute).
        with('ALTER TABLE logs.historical_events ALTER SORTKEY (cloudwatch_timestamp)')
      loader.ensure_sort_key!
    end

    it 'stops if metadata is unavailable rather than assuming there is no sort key' do
      allow(database).to receive(:exec_query).and_return([])
      expect(database).not_to receive(:execute)
      expect { loader.ensure_sort_key! }.to raise_error('Cannot inspect historical_events sort key')
    end
  end

  describe 'atomic replay', :aggregate_failures do
    before do
      # Use real local SQL transactions to verify rollback and replay. COPY,
      # SUPER, and physical sort keys still require the host-run Redshift check.
      connection.execute(
        'CREATE TABLE logs.historical_events (LIKE logs.events INCLUDING DEFAULTS)',
      )
      connection.execute(
        'CREATE TEMP TABLE historical_extracted (LIKE logs.events INCLUDING DEFAULTS)',
      )
      connection.execute(<<~SQL)
        INSERT INTO historical_extracted (id, cloudwatch_timestamp, message)
        VALUES ('new-event', '2024-01-01 00:00:00.123', '{"id":"new-event"}')
      SQL
      loader.instance_variable_get(:@counts)[:accepted_records] = 1
    end

    after do
      connection.execute('DROP TABLE IF EXISTS historical_extracted')
      connection.execute('DROP TABLE IF EXISTS logs.historical_events')
    end

    def seed_existing
      connection.execute(<<~SQL)
        INSERT INTO logs.historical_events (id, cloudwatch_timestamp)
        VALUES ('old-event', '2024-01-01 00:00:00.456'),
               ('outside-event', '2023-12-31 23:59:59')
      SQL
    end

    it 'refuses an overlapping window without the explicit replay flag' do
      seed_existing
      expect { loader.replace_or_insert }.to raise_error(/--replace-window/)
      expect(connection.select_values('SELECT id FROM logs.historical_events ORDER BY id')).
        to eq(['old-event', 'outside-event'])
    end

    it 'replays the window without accumulating rows or changing adjacent history' do
      seed_existing
      loader.instance_variable_set(:@replace_window, true)
      2.times { loader.replace_or_insert }
      expect(connection.select_values('SELECT id FROM logs.historical_events ORDER BY id')).
        to eq(['new-event', 'outside-event'])
    end

    it 'rolls back deletion when the inserted count fails validation' do
      seed_existing
      loader.instance_variable_set(:@replace_window, true)
      loader.instance_variable_get(:@counts)[:accepted_records] = 2
      expect { loader.replace_or_insert }.to raise_error(/Target count mismatch/)
      expect(connection.select_values('SELECT id FROM logs.historical_events ORDER BY id')).
        to eq(['old-event', 'outside-event'])
    end

    it 'preserves duplicate IDs within the batch and outside the window on replay' do
      connection.execute(<<~SQL)
        INSERT INTO logs.historical_events (id, cloudwatch_timestamp)
        VALUES ('new-event', '2023-12-31 23:59:59')
      SQL
      connection.execute(<<~SQL)
        INSERT INTO historical_extracted (id, cloudwatch_timestamp, message)
        VALUES ('new-event', '2024-01-01 00:00:00.456', '{"id":"new-event","name":"second"}')
      SQL
      loader.instance_variable_get(:@counts)[:accepted_records] = 2
      loader.instance_variable_set(:@replace_window, true)
      2.times { loader.replace_or_insert }
      expect(connection.select_value('SELECT COUNT(*) FROM logs.historical_events').to_i).to eq(3)
      window_count = connection.select_value(
        "SELECT COUNT(*) FROM logs.historical_events WHERE #{loader.window_predicate}",
      ).to_i
      expect(window_count).to eq(2)
      messages = connection.select_values(
        "SELECT message FROM logs.historical_events WHERE #{loader.window_predicate} " \
        "ORDER BY cloudwatch_timestamp",
      )
      expect(messages.map { |message| JSON.parse(message)['name'] }).to eq([nil, 'second'])
    end

    it 'detects column drift before loading the destination' do
      expect { loader.ensure_target! }.not_to raise_error
      connection.execute('ALTER TABLE logs.historical_events ADD COLUMN unexpected VARCHAR(10)')
      expect { loader.ensure_target! }.to raise_error(/columns differ/)
    end
  end
end
