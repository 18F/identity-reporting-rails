require 'rails_helper'

RSpec.describe 'schema dumps' do
  %w[data_warehouse worker_jobs].each do |database|
    it "db/#{database}_schema.rb is at the newest #{database} migration" do
      newest = Rails.root.glob("db/#{database}_migrate/*.rb").map { |f| f.basename.to_s.to_i }.max
      version = Rails.root.join("db/#{database}_schema.rb").read[/define\(version: ([\d_]+)\)/, 1]

      expect(version.delete('_').to_i).to eq(newest)
    end
  end
end
