// Polyfill for Node.js < 20 to support undici/fetch (Required by MCP servers on Node 18)
if (typeof global.File === 'undefined') {
    const { Blob } = require('buffer');
    global.File = class File extends Blob {
        constructor(parts, filename, options = {}) {
            super(parts, options);
            this.name = filename;
            this.lastModified = options.lastModified || Date.now();
        }
    };
}
