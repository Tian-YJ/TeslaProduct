const path = require('node:path');
const MiniCssExtractPlugin = require('mini-css-extract-plugin');

module.exports = {
  entry: './src/main.js',
  output: { path: path.resolve(__dirname, 'dist'), filename: 'app.js', publicPath: '/assets/', clean: true },
  resolve: { extensions: ['.js'] },
  module: { rules: [
    { test: /\.js$/, exclude: /node_modules/, use: 'ts-loader' },
    { test: /\.css$/, use: [MiniCssExtractPlugin.loader, { loader: 'css-loader', options: { modules: { auto: true, namedExport: false } } }] },
  ] },
  plugins: [new MiniCssExtractPlugin({ filename: 'app.css' })],
  performance: { hints: false },
};
