VERSION=`git tag | tail -1`
COMMIT=`git rev-parse --short HEAD`
CFGPATH='core.toml'
BUILDDATE=`date "+%Y-%m-%d"`

BUILD_DIR=build
APP_NAME=crocodile

sources=$(wildcard *.go)

build = CGO_ENABLED=0 GOOS=$(1) GOARCH=$(2) go build -o ${BUILD_DIR}/$(APP_NAME)-$(1)-$(2)$(3) -ldflags "-X main.v=${VERSION} -X main.c=${COMMIT} -X main.d=${BUILDDATE}" main.go  
md5 = md5sum ${BUILD_DIR}/$(APP_NAME)-$(1)-$(2)$(3) > ${BUILD_DIR}/$(APP_NAME)-$(1)-$(2)_checksum.txt
tar =  cp core.toml ${BUILD_DIR} && tar -cvzf ${BUILD_DIR}/$(APP_NAME)-$(1)-$(2).tar.gz  -C ${BUILD_DIR}  $(APP_NAME)-$(1)-$(2)$(3) $(APP_NAME)-$(1)-$(2)_checksum.txt core.toml
delete = rm -rf ${BUILD_DIR}/$(APP_NAME)-$(1)-$(2)$(3) ${BUILD_DIR}/$(APP_NAME)-$(1)-$(2)_checksum.txt ${BUILD_DIR}/core.toml

LINUX = linux-amd64

WINDOWS = windows-amd64-.exe

DARWIN = darwin-amd64

ALL = $(LINUX) \
	$(WINDOWS) \
	$(DARWIN)

build_linux: $(LINUX:%=build/%)

build_windows: $(WINDOWS:%=build/%)

build_darwin: $(DARWIN:%=build/%)

build_all: $(ALL:%=build/%)

build/%: 
	$(call build,$(firstword $(subst -, , $*)),$(word 2, $(subst -, ,$*)),$(word 3, $(subst -, ,$*)))
	$(call md5,$(firstword $(subst -, , $*)),$(word 2, $(subst -, ,$*)),$(word 3, $(subst -, ,$*)))
	$(call tar,$(firstword $(subst -, , $*)),$(word 2, $(subst -, ,$*)),$(word 3, $(subst -, ,$*)))
	$(call delete,$(firstword $(subst -, , $*)),$(word 2, $(subst -, ,$*)),$(word 3, $(subst -, ,$*)))

clean:
	# 清理构建目录
	rm -rf ${BUILD_DIR}

proto: clean
	# 生成proto文件
	protoc --go_out=plugins=grpc:. core/proto/core.proto

build:
	# 构建crocodile服务器
	go build -o crocodile -ldflags "-X main.v=${VERSION} -X main.c=${COMMIT} -X main.d=${BUILDDATE}" main.go
frontend:
	# 构建crocodile前端
	cd web && yarn && yarn run build:prod
bindata: 
	# 生成绑定数据
		go get github.com/go-bindata/go-bindata/...
	~/go/bin/go-bindata -o=core/utils/asset/asset.go  -pkg=asset web/crocodile/... sql/... && rm -rf ./crocodile
swag:
	# 生成API文档
		go get -u github.com/swaggo/swag/cmd/swag
	~/go/bin/swag init -o core/docs
vet:
	# 检查代码是否符合Go语言规范
	go vet main.go
runs:
	# 启动crocodile服务器
	go run -ldflags "-X main.v=${VERSION} -X main.c=${COMMIT} -X main.d=${BUILDDATE}" main.go server -c ${CFGPATH}
runc:
	# 启动crocodile客户端
	go run -ldflags "-X main.v=${VERSION} -X main.c=${COMMIT} -X main.d=${BUILDDATE}" main.go client -c ${CFGPATH}
version:
	# 检查crocodile最新版本
	go run -ldflags "-X main.v=${VERSION} -X main.c=${COMMIT} -X main.d=${BUILDDATE}" main.go version
run:
	# 启动crocodile服务器
	go run -ldflags "-X main.v=${VERSION} -X main.c=${COMMIT} -X main.d=${BUILDDATE}" main.go