#!/bin/bash

# Installation script for Parquet File Compactor
# Usage: ./install.sh [--user] [--config-dir PATH] [--data-dir PATH]

set -e

# Default values
INSTALL_USER_ONLY=false
CONFIG_DIR="/etc/compactor"
DATA_DIR="/opt/compactor/data"
BINARY_DIR="/usr/local/bin"
SERVICE_DIR="/etc/systemd/system"

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --user)
            INSTALL_USER_ONLY=true
            CONFIG_DIR="$HOME/.config/compactor"
            DATA_DIR="$HOME/.local/share/compactor/data"
            BINARY_DIR="$HOME/.local/bin"
            SERVICE_DIR="$HOME/.config/systemd/user"
            shift
            ;;
        --config-dir)
            CONFIG_DIR="$2"
            shift 2
            ;;
        --data-dir)
            DATA_DIR="$2"
            shift 2
            ;;
        *)
            echo "Unknown option: $1"
            echo "Usage: $0 [--user] [--config-dir PATH] [--data-dir PATH]"
            exit 1
            ;;
    esac
done

echo "Installing Parquet File Compactor..."
echo "Config directory: $CONFIG_DIR"
echo "Data directory: $DATA_DIR"
echo "Binary directory: $BINARY_DIR"

# Build the project
echo "Building compactor..."
if ! command -v cargo &> /dev/null; then
    echo "Error: Rust/Cargo not found. Please install Rust first."
    echo "Visit: https://rustup.rs/"
    exit 1
fi

cargo build --release

# Create directories
echo "Creating directories..."
if [ "$INSTALL_USER_ONLY" = true ]; then
    mkdir -p "$CONFIG_DIR" "$DATA_DIR" "$BINARY_DIR" "$SERVICE_DIR"
else
    sudo mkdir -p "$CONFIG_DIR" "$DATA_DIR"
    sudo mkdir -p "$BINARY_DIR"
fi

# Install binary
echo "Installing binary..."
if [ "$INSTALL_USER_ONLY" = true ]; then
    cp target/release/compactor "$BINARY_DIR/"
    chmod +x "$BINARY_DIR/compactor"
else
    sudo cp target/release/compactor "$BINARY_DIR/"
    sudo chmod +x "$BINARY_DIR/compactor"
fi

# Install config file
echo "Installing configuration..."
if [ ! -f "$CONFIG_DIR/config.toml" ]; then
    if [ "$INSTALL_USER_ONLY" = true ]; then
        cp config.toml.example "$CONFIG_DIR/config.toml"
        # Update paths in config for user installation
        sed -i "s|bucket_store = \"./data\"|bucket_store = \"$DATA_DIR\"|" "$CONFIG_DIR/config.toml"
    else
        sudo cp config.toml.example "$CONFIG_DIR/config.toml"
        # Update paths in config for system installation
        sudo sed -i "s|bucket_store = \"./data\"|bucket_store = \"$DATA_DIR\"|" "$CONFIG_DIR/config.toml"
    fi
    echo "Configuration file created at $CONFIG_DIR/config.toml"
else
    echo "Configuration file already exists at $CONFIG_DIR/config.toml"
fi

# Create user for system installation
if [ "$INSTALL_USER_ONLY" = false ]; then
    if ! id "compactor" &>/dev/null; then
        echo "Creating compactor user..."
        sudo useradd -r -s /bin/false -d "$DATA_DIR" compactor
    fi
    
    # Set ownership
    sudo chown -R compactor:compactor "$DATA_DIR"
    sudo chown compactor:compactor "$CONFIG_DIR/config.toml"
fi

# Install systemd service
if [ "$INSTALL_USER_ONLY" = true ]; then
    echo "Installing user systemd service..."
    sed "s|/opt/compactor|$DATA_DIR|g; s|/etc/compactor/config.toml|$CONFIG_DIR/config.toml|g" compactor.service > "$SERVICE_DIR/compactor.service"
    sed -i "/User=compactor/d; /Group=compactor/d" "$SERVICE_DIR/compactor.service"
    systemctl --user daemon-reload
    echo "To enable the service: systemctl --user enable compactor"
    echo "To start the service: systemctl --user start compactor"
else
    echo "Installing system systemd service..."
    sudo cp compactor.service "$SERVICE_DIR/"
    sudo sed -i "s|/opt/compactor|$(dirname "$DATA_DIR")|g; s|/etc/compactor/config.toml|$CONFIG_DIR/config.toml|g" "$SERVICE_DIR/compactor.service"
    sudo systemctl daemon-reload
    echo "To enable the service: sudo systemctl enable compactor"
    echo "To start the service: sudo systemctl start compactor"
fi

echo ""
echo "Installation completed successfully!"
echo ""
echo "Configuration file: $CONFIG_DIR/config.toml"
echo "Data directory: $DATA_DIR"
echo "Binary: $BINARY_DIR/compactor"
echo ""
echo "Next steps:"
echo "1. Edit the configuration file to match your setup"
echo "2. Ensure your Parquet files are in the bucket store directory"
if [ "$INSTALL_USER_ONLY" = true ]; then
    echo "3. Enable and start the service: systemctl --user enable --now compactor"
    echo "4. Check service status: systemctl --user status compactor"
    echo "5. View logs: journalctl --user -u compactor -f"
else
    echo "3. Enable and start the service: sudo systemctl enable --now compactor"
    echo "4. Check service status: sudo systemctl status compactor"
    echo "5. View logs: sudo journalctl -u compactor -f"
fi
