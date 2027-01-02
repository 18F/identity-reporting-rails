# Local Development

## Installing on your local machine

This installation method is meant for those who are familiar with setting up local development environments on their machines. If you encounter errors, see [Troubleshooting Local Development](troubleshooting.md).

We recommend using [Homebrew](https://brew.sh/), [rbenv](https://github.com/rbenv/rbenv) or other version management tooling to install the below dependencies; while we don't anticipate changing these frequently, this will ensure that you will be able to easily switch to different versions as needed.

### Dependencies

Installing the packages differs slightly if you're on a macOS or a different OS.

If using macOS:

1. Install [rbenv](https://github.com/rbenv/rbenv) (lets you install and switch between different versions of Ruby)
1. Install Ruby. Choose the version [in the `.ruby-version` file](../.ruby-version)
1. Run `brew bundle` to install PostgreSQL and Redis, then start them with `brew services start postgresql@16` and `brew services start redis`
1. Continue to the [set up local environment section](#set-up-local-environment).

If not using macOS:

1. To start, make sure you have the following dependencies installed and a working development environment:

    - [rbenv](https://github.com/rbenv/rbenv) (lets you install and switch between different versions of Ruby)
    - Ruby. Choose the version [in the `.ruby-version` file](../.ruby-version)
    - [PostgreSQL](http://www.postgresql.org/download/)
    - [Redis 7+](http://redis.io/)

2. Test that you have Postgres and Redis running.

3. Continue to the [set up local environment section](#set-up-local-environment).

### Set up local environment

1. Run the following command to set up your local environment:

    ```
    $ make setup
    ```

    This command installs the required gems and sets up the database. Check out our [Makefile commands](../Makefile) to learn more about what this command does.

1. Now that you have everything installed, you can run the following command to start your local server:

    ```
    $ make run
    ```

    To check that it is running, open `localhost:3000/up` in your browser. It shows a green page.

### Running tests locally

  Identity Reporting uses the following tools for our testing:

  - [RSpec](https://relishapp.com/rspec/rspec-core/docs/command-line)

  To run our full test suite locally, use the following command:

  ```
  $ make test
  ```

  To run only some of the tests, pass the files to RSpec:

  ```
  $ bundle exec rspec spec/services/redshift_sync_spec.rb
  ```

Check out our [Makefile commands](../Makefile) and learn more about how you can customize this command to run specific tests using rspec

## Linting

Run `make lint` to look for errors; `make lintfix` can repair some linting errors.


## Running jobs

We run background jobs / workers with ActiveJob and GoodJob. You shouldn't normally have to start it manually because `make run` runs [the `Procfile`](../Procfile), which handles it. The manual command is: `bundle exec good_job start`
