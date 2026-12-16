class CreateLogsHistoricalEvents < ActiveRecord::Migration[8.1]
  def change
    reversible do |dir|
      dir.up { execute 'CREATE TABLE IF NOT EXISTS logs.historical_events (LIKE logs.events)' }
      dir.down { execute 'DROP TABLE IF EXISTS logs.historical_events' }
    end
  end
end
