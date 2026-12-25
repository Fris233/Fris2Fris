# Fris2Fris

A prebuilt version for both windows and linux exists. Download and extract the zip file and run the interface.
(Note: delaytest and losstest don't work on windows, you can however run the linux files through wsl)

If for some reason, it doesn't work for you, build it for yourself as described below:

Steps to run:
  1- Install rust (make sure by running 'cargo --version' in your terminal)
  2- Clone the project github (or download zip file)
  3- Go to Fris2Fris folder which contains cargo.toml
  4- Open terminal from that folder and run:
      cargo build --release --bin server
      cargo build --release --bin client
      cargo build --release --bin interface

  5- You will now have executable files in your target/release/ folder for both server, client, and interface.
  6- run the interface, and write whatever test you want.
  7- Watch the chunks fly!
