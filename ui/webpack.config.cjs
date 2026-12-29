const path = require('path');
const HtmlWebpackPlugin = require('html-webpack-plugin');

module.exports = {
  entry: './src/main.jsx',
  output: {
    path: path.resolve(__dirname, 'dist'),
    filename: '[name].[contenthash].js',
    clean: true,
    // Clean path-based routing means the app can be served from any depth
    // (/credentials/new); assets must resolve from the site root, not relative
    // to the current path.
    publicPath: '/',
  },
  module: {
    rules: [
      {test: /\.jsx?$/, exclude: /node_modules/, use: 'babel-loader'},
      {test: /\.css$/, use: ['style-loader', 'css-loader']},
    ],
  },
  resolve: {extensions: ['.js', '.jsx']},
  plugins: [new HtmlWebpackPlugin({template: './src/index.html'})],
  devServer: {
    port: 3000,
    allowedHosts: [ 'localhost','all'], // TODO: make all a configurable value via env or something.
    historyApiFallback: true,
    proxy: [{context: ['/api'], target: process.env.CDROM_API_URL || 'http://localhost:8080', ws: true}],
  },
};