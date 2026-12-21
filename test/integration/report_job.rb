# frozen_string_literal: true

class ReportJob < ActiveJob::Base
  discard_on KeyError

  def perform(action)
    File.open("runs", "a") { |file| file.puts action }
    raise KeyError if action == "discard"
    raise ArgumentError if action == "fail"
  end
end
