# frozen_string_literal: true

class ReportJob < ActiveJob::Base
  discard_on KeyError

  def perform(action)
    if action == "change_directory"
      Thread.new do
        Dir.chdir(Rails.root.join("app")) { File.write(Rails.root.join("changed-directory"), Dir.pwd) }
      end.value
    end

    File.open("runs", "a") { |file| file.puts action }
    raise KeyError if action == "discard"
    raise ArgumentError if action == "fail"
  end
end
