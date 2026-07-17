package com.rag.proto.cache.v1;

import static io.grpc.MethodDescriptor.generateFullMethodName;

/**
 */
@javax.annotation.Generated(
    value = "by gRPC proto compiler (version 1.65.1)",
    comments = "Source: cache/v1/cache.proto")
@io.grpc.stub.annotations.GrpcGenerated
public final class CacheServiceGrpc {

  private CacheServiceGrpc() {}

  public static final java.lang.String SERVICE_NAME = "rag.cache.v1.CacheService";

  // Static method descriptors that strictly reflect the proto.
  private static volatile io.grpc.MethodDescriptor<com.rag.proto.cache.v1.SetCacheRequest,
      com.rag.proto.cache.v1.SetCacheResponse> getSetCacheMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "SetCache",
      requestType = com.rag.proto.cache.v1.SetCacheRequest.class,
      responseType = com.rag.proto.cache.v1.SetCacheResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.rag.proto.cache.v1.SetCacheRequest,
      com.rag.proto.cache.v1.SetCacheResponse> getSetCacheMethod() {
    io.grpc.MethodDescriptor<com.rag.proto.cache.v1.SetCacheRequest, com.rag.proto.cache.v1.SetCacheResponse> getSetCacheMethod;
    if ((getSetCacheMethod = CacheServiceGrpc.getSetCacheMethod) == null) {
      synchronized (CacheServiceGrpc.class) {
        if ((getSetCacheMethod = CacheServiceGrpc.getSetCacheMethod) == null) {
          CacheServiceGrpc.getSetCacheMethod = getSetCacheMethod =
              io.grpc.MethodDescriptor.<com.rag.proto.cache.v1.SetCacheRequest, com.rag.proto.cache.v1.SetCacheResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "SetCache"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.rag.proto.cache.v1.SetCacheRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.rag.proto.cache.v1.SetCacheResponse.getDefaultInstance()))
              .setSchemaDescriptor(new CacheServiceMethodDescriptorSupplier("SetCache"))
              .build();
        }
      }
    }
    return getSetCacheMethod;
  }

  private static volatile io.grpc.MethodDescriptor<com.rag.proto.cache.v1.ClearL1Request,
      com.rag.proto.cache.v1.ClearL1Response> getClearL1Method;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ClearL1",
      requestType = com.rag.proto.cache.v1.ClearL1Request.class,
      responseType = com.rag.proto.cache.v1.ClearL1Response.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.rag.proto.cache.v1.ClearL1Request,
      com.rag.proto.cache.v1.ClearL1Response> getClearL1Method() {
    io.grpc.MethodDescriptor<com.rag.proto.cache.v1.ClearL1Request, com.rag.proto.cache.v1.ClearL1Response> getClearL1Method;
    if ((getClearL1Method = CacheServiceGrpc.getClearL1Method) == null) {
      synchronized (CacheServiceGrpc.class) {
        if ((getClearL1Method = CacheServiceGrpc.getClearL1Method) == null) {
          CacheServiceGrpc.getClearL1Method = getClearL1Method =
              io.grpc.MethodDescriptor.<com.rag.proto.cache.v1.ClearL1Request, com.rag.proto.cache.v1.ClearL1Response>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ClearL1"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.rag.proto.cache.v1.ClearL1Request.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.rag.proto.cache.v1.ClearL1Response.getDefaultInstance()))
              .setSchemaDescriptor(new CacheServiceMethodDescriptorSupplier("ClearL1"))
              .build();
        }
      }
    }
    return getClearL1Method;
  }

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static CacheServiceStub newStub(io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<CacheServiceStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<CacheServiceStub>() {
        @java.lang.Override
        public CacheServiceStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new CacheServiceStub(channel, callOptions);
        }
      };
    return CacheServiceStub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static CacheServiceBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<CacheServiceBlockingStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<CacheServiceBlockingStub>() {
        @java.lang.Override
        public CacheServiceBlockingStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new CacheServiceBlockingStub(channel, callOptions);
        }
      };
    return CacheServiceBlockingStub.newStub(factory, channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary calls on the service
   */
  public static CacheServiceFutureStub newFutureStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<CacheServiceFutureStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<CacheServiceFutureStub>() {
        @java.lang.Override
        public CacheServiceFutureStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new CacheServiceFutureStub(channel, callOptions);
        }
      };
    return CacheServiceFutureStub.newStub(factory, channel);
  }

  /**
   */
  public interface AsyncService {

    /**
     */
    default void setCache(com.rag.proto.cache.v1.SetCacheRequest request,
        io.grpc.stub.StreamObserver<com.rag.proto.cache.v1.SetCacheResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getSetCacheMethod(), responseObserver);
    }

    /**
     */
    default void clearL1(com.rag.proto.cache.v1.ClearL1Request request,
        io.grpc.stub.StreamObserver<com.rag.proto.cache.v1.ClearL1Response> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getClearL1Method(), responseObserver);
    }
  }

  /**
   * Base class for the server implementation of the service CacheService.
   */
  public static abstract class CacheServiceImplBase
      implements io.grpc.BindableService, AsyncService {

    @java.lang.Override public final io.grpc.ServerServiceDefinition bindService() {
      return CacheServiceGrpc.bindService(this);
    }
  }

  /**
   * A stub to allow clients to do asynchronous rpc calls to service CacheService.
   */
  public static final class CacheServiceStub
      extends io.grpc.stub.AbstractAsyncStub<CacheServiceStub> {
    private CacheServiceStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected CacheServiceStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new CacheServiceStub(channel, callOptions);
    }

    /**
     */
    public void setCache(com.rag.proto.cache.v1.SetCacheRequest request,
        io.grpc.stub.StreamObserver<com.rag.proto.cache.v1.SetCacheResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getSetCacheMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void clearL1(com.rag.proto.cache.v1.ClearL1Request request,
        io.grpc.stub.StreamObserver<com.rag.proto.cache.v1.ClearL1Response> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getClearL1Method(), getCallOptions()), request, responseObserver);
    }
  }

  /**
   * A stub to allow clients to do synchronous rpc calls to service CacheService.
   */
  public static final class CacheServiceBlockingStub
      extends io.grpc.stub.AbstractBlockingStub<CacheServiceBlockingStub> {
    private CacheServiceBlockingStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected CacheServiceBlockingStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new CacheServiceBlockingStub(channel, callOptions);
    }

    /**
     */
    public com.rag.proto.cache.v1.SetCacheResponse setCache(com.rag.proto.cache.v1.SetCacheRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getSetCacheMethod(), getCallOptions(), request);
    }

    /**
     */
    public com.rag.proto.cache.v1.ClearL1Response clearL1(com.rag.proto.cache.v1.ClearL1Request request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getClearL1Method(), getCallOptions(), request);
    }
  }

  /**
   * A stub to allow clients to do ListenableFuture-style rpc calls to service CacheService.
   */
  public static final class CacheServiceFutureStub
      extends io.grpc.stub.AbstractFutureStub<CacheServiceFutureStub> {
    private CacheServiceFutureStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected CacheServiceFutureStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new CacheServiceFutureStub(channel, callOptions);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.rag.proto.cache.v1.SetCacheResponse> setCache(
        com.rag.proto.cache.v1.SetCacheRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getSetCacheMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<com.rag.proto.cache.v1.ClearL1Response> clearL1(
        com.rag.proto.cache.v1.ClearL1Request request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getClearL1Method(), getCallOptions()), request);
    }
  }

  private static final int METHODID_SET_CACHE = 0;
  private static final int METHODID_CLEAR_L1 = 1;

  private static final class MethodHandlers<Req, Resp> implements
      io.grpc.stub.ServerCalls.UnaryMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ServerStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ClientStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.BidiStreamingMethod<Req, Resp> {
    private final AsyncService serviceImpl;
    private final int methodId;

    MethodHandlers(AsyncService serviceImpl, int methodId) {
      this.serviceImpl = serviceImpl;
      this.methodId = methodId;
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public void invoke(Req request, io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        case METHODID_SET_CACHE:
          serviceImpl.setCache((com.rag.proto.cache.v1.SetCacheRequest) request,
              (io.grpc.stub.StreamObserver<com.rag.proto.cache.v1.SetCacheResponse>) responseObserver);
          break;
        case METHODID_CLEAR_L1:
          serviceImpl.clearL1((com.rag.proto.cache.v1.ClearL1Request) request,
              (io.grpc.stub.StreamObserver<com.rag.proto.cache.v1.ClearL1Response>) responseObserver);
          break;
        default:
          throw new AssertionError();
      }
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public io.grpc.stub.StreamObserver<Req> invoke(
        io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        default:
          throw new AssertionError();
      }
    }
  }

  public static final io.grpc.ServerServiceDefinition bindService(AsyncService service) {
    return io.grpc.ServerServiceDefinition.builder(getServiceDescriptor())
        .addMethod(
          getSetCacheMethod(),
          io.grpc.stub.ServerCalls.asyncUnaryCall(
            new MethodHandlers<
              com.rag.proto.cache.v1.SetCacheRequest,
              com.rag.proto.cache.v1.SetCacheResponse>(
                service, METHODID_SET_CACHE)))
        .addMethod(
          getClearL1Method(),
          io.grpc.stub.ServerCalls.asyncUnaryCall(
            new MethodHandlers<
              com.rag.proto.cache.v1.ClearL1Request,
              com.rag.proto.cache.v1.ClearL1Response>(
                service, METHODID_CLEAR_L1)))
        .build();
  }

  private static abstract class CacheServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoFileDescriptorSupplier, io.grpc.protobuf.ProtoServiceDescriptorSupplier {
    CacheServiceBaseDescriptorSupplier() {}

    @java.lang.Override
    public com.google.protobuf.Descriptors.FileDescriptor getFileDescriptor() {
      return com.rag.proto.cache.v1.CacheProto.getDescriptor();
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.ServiceDescriptor getServiceDescriptor() {
      return getFileDescriptor().findServiceByName("CacheService");
    }
  }

  private static final class CacheServiceFileDescriptorSupplier
      extends CacheServiceBaseDescriptorSupplier {
    CacheServiceFileDescriptorSupplier() {}
  }

  private static final class CacheServiceMethodDescriptorSupplier
      extends CacheServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoMethodDescriptorSupplier {
    private final java.lang.String methodName;

    CacheServiceMethodDescriptorSupplier(java.lang.String methodName) {
      this.methodName = methodName;
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.MethodDescriptor getMethodDescriptor() {
      return getServiceDescriptor().findMethodByName(methodName);
    }
  }

  private static volatile io.grpc.ServiceDescriptor serviceDescriptor;

  public static io.grpc.ServiceDescriptor getServiceDescriptor() {
    io.grpc.ServiceDescriptor result = serviceDescriptor;
    if (result == null) {
      synchronized (CacheServiceGrpc.class) {
        result = serviceDescriptor;
        if (result == null) {
          serviceDescriptor = result = io.grpc.ServiceDescriptor.newBuilder(SERVICE_NAME)
              .setSchemaDescriptor(new CacheServiceFileDescriptorSupplier())
              .addMethod(getSetCacheMethod())
              .addMethod(getClearL1Method())
              .build();
        }
      }
    }
    return result;
  }
}
